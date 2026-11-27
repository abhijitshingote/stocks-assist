#!/usr/bin/env python3
"""
Market Breadth Update Script
Computes and stores daily market breadth metrics:
- Stocks above/below 50DMA
- Stocks above/below 200DMA
- Stocks that moved 4%+ higher/lower in a day
- Advances/declines, cumulative A/D line, McClellan Oscillator
- 52-week (252-session) new highs/lows
"""

import os
import sys
from datetime import datetime
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from dotenv import load_dotenv
import time
import pandas as pd
import pytz

# Add backend and db_scripts to Python path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../../backend'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../..'))
from models import Base, MarketBreadth
from db_scripts.logger import get_logger, write_summary, flush_logger, format_duration

# Script name for logging
SCRIPT_NAME = 'market_breadth_update'
logger = get_logger(SCRIPT_NAME)

MIN_STOCKS_PER_DAY = 1000
NEW_HL_SESSIONS = 252
# Calendar days covering NEW_HL_SESSIONS sessions plus holidays
LOOKBACK_DAYS = 400
MCCLELLAN_FAST = 19
MCCLELLAN_SLOW = 39

NEW_COLUMNS = {
    'advances': 'INTEGER',
    'declines': 'INTEGER',
    'ad_line': 'INTEGER',
    'mcclellan_osc': 'DOUBLE PRECISION',
    'new_highs_52w': 'INTEGER',
    'new_lows_52w': 'INTEGER',
}

# Load environment variables
load_dotenv()


def get_eastern_datetime():
    """Get current datetime in Eastern Time"""
    eastern = pytz.timezone('US/Eastern')
    return datetime.now(eastern)


def init_db():
    """Initialize database connection"""
    DATABASE_URL = os.getenv('DATABASE_URL')
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL not found in environment variables")
    
    engine = create_engine(DATABASE_URL)
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    return Session(), engine


def ensure_columns(connection):
    """Add columns introduced after the table was first created"""
    for name, col_type in NEW_COLUMNS.items():
        connection.execute(text(f"ALTER TABLE market_breadth ADD COLUMN IF NOT EXISTS {name} {col_type}"))
    connection.commit()


def get_last_processed_date(connection):
    """Last processed date; None forces a full reload (empty table or rows missing A/D columns)"""
    missing = connection.execute(text("SELECT COUNT(*) FROM market_breadth WHERE advances IS NULL")).scalar()
    if missing:
        logger.info(f"{missing} rows missing advance/decline data; forcing full reload")
        return None
    result = connection.execute(text("SELECT MAX(date) FROM market_breadth"))
    last_date = result.scalar()
    return last_date


def update_cumulative_series(connection):
    """Recompute ad_line and mcclellan_osc over the full table (both depend on all prior days)"""
    rows = connection.execute(text(
        "SELECT date, advances, declines FROM market_breadth ORDER BY date"
    )).fetchall()
    if not rows:
        return
    df = pd.DataFrame(rows, columns=['date', 'advances', 'declines'])
    net = (df['advances'].fillna(0) - df['declines'].fillna(0)).astype(float)
    df['ad_line'] = net.cumsum().astype(int)
    fast = net.ewm(alpha=2 / (MCCLELLAN_FAST + 1), adjust=False).mean()
    slow = net.ewm(alpha=2 / (MCCLELLAN_SLOW + 1), adjust=False).mean()
    df['mcclellan_osc'] = (fast - slow).round(2)
    connection.execute(
        text("UPDATE market_breadth SET ad_line = :ad_line, mcclellan_osc = :mcclellan_osc WHERE date = :date"),
        [{'date': r.date, 'ad_line': int(r.ad_line), 'mcclellan_osc': float(r.mcclellan_osc)}
         for r in df.itertuples()],
    )
    connection.commit()
    logger.info(f"Updated ad_line / mcclellan_osc for {len(df)} days")


def compute_and_load_breadth(connection, start_date=None):
    """
    Compute market breadth metrics for all dates and insert into market_breadth table.
    Uses INSERT ... ON CONFLICT to handle updates for existing dates.
    """
    logger.info("Computing market breadth data...")
    
    # Window functions (prev close, 252-session high/low) need history before start_date,
    # so read a lookback buffer and only emit dates after start_date.
    source_filter = ""
    output_filter = ""
    if start_date:
        source_filter = f"AND o.date > DATE '{start_date}' - INTERVAL '{LOOKBACK_DAYS} days'"
        output_filter = f"AND date > '{start_date}'"
    
    # The comprehensive SQL query to compute market breadth
    breadth_query = f"""
    WITH daily_data AS (
        SELECT
            o.date,
            o.ticker,
            o.close,
            o.high,
            o.low,
            h.dma_50,
            h.dma_200,
            LAG(o.close) OVER w AS prev_close,
            MAX(o.high) OVER w52 AS high_52w,
            MIN(o.low) OVER w52 AS low_52w,
            COUNT(*) OVER w52 AS sessions_52w
        FROM ohlc o
        JOIN ticker_moving_averages h ON o.ticker = h.ticker AND o.date = h.date
        JOIN tickers t ON o.ticker = t.ticker
        WHERE t.is_actively_trading = TRUE
          AND t.is_etf = FALSE
          AND t.is_fund = FALSE
          {source_filter}
        WINDOW w AS (PARTITION BY o.ticker ORDER BY o.date),
               w52 AS (PARTITION BY o.ticker ORDER BY o.date ROWS BETWEEN {NEW_HL_SESSIONS - 1} PRECEDING AND CURRENT ROW)
    ),
    daily_returns AS (
        SELECT
            date,
            ticker,
            close,
            prev_close,
            dma_50,
            dma_200,
            sessions_52w = {NEW_HL_SESSIONS} AND high >= high_52w AS is_new_high,
            sessions_52w = {NEW_HL_SESSIONS} AND low <= low_52w AS is_new_low,
            CASE WHEN prev_close > 0 THEN ((close - prev_close) / prev_close * 100) ELSE NULL END AS daily_return
        FROM daily_data
        WHERE prev_close IS NOT NULL
          {output_filter}
    ),
    breadth_metrics AS (
        SELECT
            date,
            COUNT(*) AS total_stocks,
            COUNT(*) FILTER (WHERE close > dma_50 AND dma_50 IS NOT NULL) AS above_50dma,
            COUNT(*) FILTER (WHERE close < dma_50 AND dma_50 IS NOT NULL) AS below_50dma,
            COUNT(*) FILTER (WHERE close > dma_200 AND dma_200 IS NOT NULL) AS above_200dma,
            COUNT(*) FILTER (WHERE close < dma_200 AND dma_200 IS NOT NULL) AS below_200dma,
            COUNT(*) FILTER (WHERE daily_return >= 4) AS up_4pct,
            COUNT(*) FILTER (WHERE daily_return <= -4) AS down_4pct,
            COUNT(*) FILTER (WHERE close > prev_close) AS advances,
            COUNT(*) FILTER (WHERE close < prev_close) AS declines,
            COUNT(*) FILTER (WHERE is_new_high) AS new_highs_52w,
            COUNT(*) FILTER (WHERE is_new_low) AS new_lows_52w
        FROM daily_returns
        WHERE dma_50 IS NOT NULL OR dma_200 IS NOT NULL
        GROUP BY date
        -- ohlc has stray weekend/holiday bars for a handful of tickers; a real session has ~5k+
        HAVING COUNT(*) >= {MIN_STOCKS_PER_DAY}
    )
    INSERT INTO market_breadth (date, above_50dma, below_50dma, above_200dma, below_200dma, up_4pct, down_4pct,
                                advances, declines, new_highs_52w, new_lows_52w, total_stocks, created_at, updated_at)
    SELECT
        date,
        above_50dma,
        below_50dma,
        above_200dma,
        below_200dma,
        up_4pct,
        down_4pct,
        advances,
        declines,
        new_highs_52w,
        new_lows_52w,
        total_stocks,
        NOW(),
        NOW()
    FROM breadth_metrics
    ON CONFLICT (date) 
    DO UPDATE SET 
        above_50dma = EXCLUDED.above_50dma,
        below_50dma = EXCLUDED.below_50dma,
        above_200dma = EXCLUDED.above_200dma,
        below_200dma = EXCLUDED.below_200dma,
        up_4pct = EXCLUDED.up_4pct,
        down_4pct = EXCLUDED.down_4pct,
        advances = EXCLUDED.advances,
        declines = EXCLUDED.declines,
        new_highs_52w = EXCLUDED.new_highs_52w,
        new_lows_52w = EXCLUDED.new_lows_52w,
        total_stocks = EXCLUDED.total_stocks,
        updated_at = NOW()
    """
    
    result = connection.execute(text(breadth_query))
    connection.commit()

    update_cumulative_series(connection)
    
    # Get count of rows in table
    count_result = connection.execute(text("SELECT COUNT(*) FROM market_breadth"))
    total_count = count_result.scalar()
    
    # Get date range
    range_result = connection.execute(text("SELECT MIN(date), MAX(date) FROM market_breadth"))
    min_date, max_date = range_result.fetchone()
    
    logger.info(f"Market breadth table now has {total_count} rows")
    if min_date and max_date:
        logger.info(f"Date range: {min_date} to {max_date}")
    
    return total_count


def main():
    """Main function to update market_breadth table"""
    overall_start = time.time()
    logger.info("=" * 60)
    logger.info("=== Starting Market Breadth Update ===")
    logger.info("=" * 60)
    
    session, engine = init_db()
    
    try:
        with engine.connect() as connection:
            ensure_columns(connection)
            # Check if we should do incremental update
            last_date = get_last_processed_date(connection)
            
            if last_date:
                logger.info(f"Last processed date: {last_date}")
                logger.info("Running incremental update for new dates...")
                total_count = compute_and_load_breadth(connection, start_date=last_date)
            else:
                logger.info("No existing data found. Running full historical load...")
                total_count = compute_and_load_breadth(connection)
            
            logger.info(f"Successfully updated market_breadth: {total_count} records")
            total_time = time.time() - overall_start
            write_summary(SCRIPT_NAME, 'SUCCESS', f'Updated {total_count} days of breadth data', total_count, duration_seconds=total_time)
            
    except Exception as e:
        logger.error(f"Error in market breadth update: {str(e)}")
        total_time = time.time() - overall_start
        write_summary(SCRIPT_NAME, 'FAILED', str(e), duration_seconds=total_time)
        raise
    finally:
        session.close()
        total_time = time.time() - overall_start
        logger.info("=" * 60)
        logger.info(f"=== Market Breadth Update Completed in {format_duration(total_time)} ===")
        logger.info("=" * 60)
        flush_logger(SCRIPT_NAME)


if __name__ == "__main__":
    main()
