import os
import logging
import sqlite3
import requests
import schedule
import time
import threading
from datetime import datetime, time as dt_time, timedelta
from flask import Flask, request, jsonify
import telebot
from cryptography.fernet import Fernet
from dotenv import load_dotenv
from google.cloud import storage
from threading import Thread
import calendar
import pandas as pd
import numpy as np
import random

"""
TRAD Bot: A Telegram-based trading bot for analyzing Indian market indices.

This application integrates with the NSE API to fetch live market and option chain data.
It performs advanced Open Interest (OI) analysis, including PCR ratio and Max Pain calculation.
The bot is controlled via Telegram commands and exposes a Flask web interface for health checks
and webhook integration. It features a background trading loop, state persistence in a SQLite
database, and automated backups to Google Cloud Storage.
"""

# Load environment variables
load_dotenv()

# Config
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
ENCRYPTION_KEY = os.getenv("ENCRYPTION_KEY")
DB_PATH = os.getenv("DB_PATH", "/tmp/trad_data.db")
BUCKET_NAME = os.getenv("BUCKET_NAME", "trad-bot-data")
APPROVED_USERS = [int(user_id) for user_id in os.getenv('APPROVED_USERS', '').split(',') if user_id]
KOTAK_CLIENT_ID = os.getenv("KOTAK_CLIENT_ID")
KOTAK_CONSUMER_KEY = os.getenv("KOTAK_CONSUMER_KEY")
KOTAK_SECRET = os.getenv("KOTAK_SECRET")
LOOP_SLEEP_SECONDS = int(os.getenv("LOOP_SLEEP_SECONDS", 180))

# Flask + Telebot
app = Flask(__name__)
bot = telebot.TeleBot(TELEGRAM_TOKEN)
logging.basicConfig(level=logging.INFO)

# =====================
# Security Manager
# =====================
class SecurityManager:
    def __init__(self):
        self.cipher = Fernet(ENCRYPTION_KEY.encode())

    def encrypt(self, data: str) -> str:
        return self.cipher.encrypt(data.encode()).decode()

    def decrypt(self, data: str) -> str:
        return self.cipher.decrypt(data.encode()).decode()

# =====================
# Database Manager
# =====================
class DatabaseManager:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self.init_db()

    def init_db(self):
        conn = sqlite3.connect(self.db_path)
        c = conn.cursor()
        c.executescript("""
            CREATE TABLE IF NOT EXISTS logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT, msg TEXT
            );
            CREATE TABLE IF NOT EXISTS bot_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                is_active INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS oi_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                index_name TEXT,
                pcr_ratio REAL,
                max_pain INTEGER,
                total_ce_oi INTEGER,
                total_pe_oi INTEGER,
                timestamp TEXT
            );
            INSERT OR IGNORE INTO bot_state (id, is_active) VALUES (1, 0);
        """)
        conn.commit()
        conn.close()

    def log(self, msg: str):
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute("INSERT INTO logs (ts, msg) VALUES (?, ?)", 
                             (datetime.now().isoformat(), msg))
        except sqlite3.Error as e:
            logging.error(f"DB log failed: {e}", exc_info=True)

    def read_logs(self, limit=15):
        """Reads the latest log entries from the database."""
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT ts, msg FROM logs ORDER BY id DESC LIMIT ?", (limit,))
                return cursor.fetchall()
        except sqlite3.Error as e:
            logging.error(f"DB read_logs failed: {e}", exc_info=True)
            return []

    def save_oi_data(self, index_name, oi_data):
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute("""
                    INSERT INTO oi_data (index_name, pcr_ratio, max_pain, total_ce_oi, total_pe_oi, timestamp)
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (index_name, oi_data['pcr'], oi_data['max_pain'], 
                      oi_data['total_ce_oi'], oi_data['total_pe_oi'], 
                      datetime.now().isoformat()))
        except sqlite3.Error as e:
            logging.error(f"DB save_oi_data failed: {e}", exc_info=True)

    def get_bot_state(self):
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT is_active FROM bot_state WHERE id = 1")
                result = cursor.fetchone()
                return bool(result[0]) if result else False
        except sqlite3.Error as e:
            logging.error(f"DB get_bot_state failed: {e}", exc_info=True)
            return False # Fail safe

    def save_bot_state(self, is_active):
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute("UPDATE bot_state SET is_active = ? WHERE id = 1", (1 if is_active else 0,))
        except sqlite3.Error as e:
            logging.error(f"DB save_bot_state failed: {e}", exc_info=True)

# =====================
# Cloud Storage Manager
# =====================
class CloudStorageManager:
    def __init__(self, bucket_name):
        self.bucket_name = bucket_name
        self.client = storage.Client()

    def upload_db(self):
        try:
            bucket = self.client.bucket(self.bucket_name)
            blob = bucket.blob("trad_data.db")
            blob.upload_from_filename(DB_PATH)
            logging.info("✅ Database uploaded to Cloud Storage")
        except Exception as e:
            logging.error(f"Cloud Storage upload failed: {e}", exc_info=True)

    def download_db(self):
        try:
            bucket = self.client.bucket(self.bucket_name)
            blob = bucket.blob("trad_data.db")
            if blob.exists():
                blob.download_to_filename(DB_PATH)
                logging.info("✅ Database downloaded from Cloud Storage")
                return True
        except Exception as e:
            logging.error(f"Cloud Storage download failed: {e}", exc_info=True)
        return False

# =====================
# Market Hours Checker
# =====================
def is_market_hours():
    now = datetime.now()
    if now.weekday() >= 5:  # Weekend
        return False
    start_time = dt_time(9, 15)
    end_time = dt_time(15, 30) # Corrected market end time
    return start_time <= now.time() <= end_time

# =====================
# Advanced NSE API Manager
# =====================
class NSEAPIManager:
    def __init__(self):
        self.session = requests.Session()
        self.cookies = None
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
            'Accept': 'application/json, text/plain, */*',
            'Accept-Language': 'en-US,en;q=0.9',
            'Accept-Encoding': 'gzip, deflate, br',
            'Connection': 'keep-alive',
            'DNT': '1',
            'Origin': 'https://www.nseindia.com',
            'Referer': 'https://www.nseindia.com/',
            'Sec-Fetch-Dest': 'empty',
            'Sec-Fetch-Mode': 'cors',
            'Sec-Fetch-Site': 'same-origin',
            'Pragma': 'no-cache',
            'Cache-Control': 'no-cache'
        }
        self.session.headers.update(self.headers)
        
    def get_nse_cookies(self):
        """Get fresh cookies from NSE website"""
        try:
            main_url = "https://www.nseindia.com"
            response = self.session.get(main_url, timeout=10)
            
            market_url = "https://www.nseindia.com/market-data/live-market-indices"
            response = self.session.get(market_url, timeout=10)
            
            if response.status_code == 200:
                self.cookies = response.cookies
                logging.info("✅ NSE cookies obtained successfully")
                return True
            else:
                logging.error(f"❌ Failed to get NSE cookies: {response.status_code}")
                return False
                
        except Exception as e:
            logging.error(f"❌ NSE cookie fetch failed: {e}")
            return False
            
    def make_nse_request(self, url, max_retries=3):
        """Make request to NSE API with retry mechanism"""
        for attempt in range(max_retries):
            try:
                if not self.cookies or attempt > 0:
                    self.get_nse_cookies()
                
                if not self.cookies:
                    logging.error("❌ No cookies available for NSE request")
                    continue
                
                time.sleep(random.uniform(1, 3))
                
                response = self.session.get(url, timeout=15, cookies=self.cookies)
                
                if response.status_code == 200:
                    return response.json()
                elif response.status_code == 403:
                    logging.warning(f"❌ Access denied (403), refreshing cookies...")
                    self.cookies = None
                    continue
                else:
                    logging.warning(f"❌ NSE API returned {response.status_code}, attempt {attempt + 1}")
                    
            except requests.exceptions.Timeout:
                logging.warning(f"❌ Request timeout, attempt {attempt + 1}")
            except requests.exceptions.ConnectionError:
                logging.warning(f"❌ Connection error, attempt {attempt + 1}")
            except Exception as e:
                logging.error(f"❌ NSE API request failed: {e}")
        
        logging.error(f"❌ All {max_retries} attempts failed for URL: {url}")
        return None

    def get_option_chain(self, symbol):
        """Get option chain data from NSE"""
        url = f"https://www.nseindia.com/api/option-chain-indices?symbol={symbol}"
        return self.make_nse_request(url)
    
    def get_index_data(self, symbol):
        """Get index data from NSE"""
        url = f"https://www.nseindia.com/api/quote-index?index={symbol}"
        data = self.make_nse_request(url)
        if not data:
            return None
        
        try:
            index_info = {
                'name': data['data'][0]['index'],
                'last_price': data['data'][0]['lastPrice'],
                'change': data['data'][0]['change'],
                'p_change': data['data'][0]['pChange'],
                'open': data['data'][0]['open'],
                'high': data['data'][0]['dayHigh'],
                'low': data['data'][0]['dayLow'],
                'previous_close': data['data'][0]['previousClose']
            }
            return index_info
        except (KeyError, IndexError) as e:
            logging.error(f"❌ Error parsing index data: {e}")
            return None


# =====================
# Kotak Securities API Manager
# =====================
class KotakAPIManager:
    def __init__(self, client_id, consumer_key, secret):
        self.client_id = client_id
        self.consumer_key = consumer_key
        self.secret = secret
        self.base_url = "https://api.kotaksecurities.com"
        self.access_token = None
        self.expiry = None
        
    def authenticate(self):
        # This is a placeholder for a real OAuth2 flow.
        # For this bot, we'll simulate a successful authentication if credentials are present.
        if self.client_id and self.consumer_key and self.secret:
            self.access_token = "mock_access_token_for_testing"
            self.expiry = datetime.now() + timedelta(hours=1)
            logging.info("✅ Mock authentication with Kotak API successful.")
            return True
        logging.warning("❌ Kotak API credentials not configured.")
        return False

    def get_historical_data(self, symbol: str, interval: str = '5minute'):
        """
        Fetches historical data.
        
        THIS IS A CRITICAL PLACEHOLDER. The mock data generation below MUST be
        replaced with a real API call to the Kotak Securities historical data endpoint.
        """
        if not self.access_token or self.expiry < datetime.now():
            logging.warning("Kotak API not authenticated. Attempting to re-authenticate.")
            if not self.authenticate():
                return None

        # --- MOCK DATA GENERATION (FOR TESTING ONLY) ---
        logging.info(f"Fetching MOCK historical data for {symbol}...")
        end_date = datetime.now()
        start_date = end_date - timedelta(days=1)
        
        dates = pd.to_datetime(pd.date_range(start=start_date, end=end_date, freq='5min'))
        price = 22000 + np.random.randn(len(dates)).cumsum() * 5
        mock_df = pd.DataFrame({
            'dt': dates, 'open': price, 'high': price + np.random.rand(len(dates)) * 20,
            'low': price - np.random.rand(len(dates)) * 20, 'close': price + np.random.randn(len(dates)) * 5,
            'volume': np.random.randint(1000, 10000, size=len(dates))
        })
        mock_df = mock_df[mock_df['dt'].dt.time.between(dt_time(9, 15), dt_time(15, 30))]
        return mock_df.to_string()

# =====================
# Bot State Management
# =====================
def set_bot_state(active: bool):
    """Sets the bot's active state and triggers a database backup."""
    state = "started" if active else "stopped"
    db.log(f"Bot {state}")
    db.save_bot_state(active)
    # Backup the state change immediately in a non-blocking way
    Thread(target=storage_manager.upload_db, daemon=True).start()

# =====================
# Background Jobs
# =====================
def run_scheduled_jobs():
    """Runs scheduled jobs in a separate thread."""
    schedule.every(6).hours.do(storage_manager.upload_db)
    logging.info("Scheduler started. DB backup scheduled every 6 hours.")
    while True:
        schedule.run_pending()
        time.sleep(60)

# =====================
# Main Trading Loop
# =====================
def main_trading_loop():
    """The main loop for the trading bot."""
    logging.info("Trading loop thread started.")
    while True:
        try:
            if not db.get_bot_state():
                time.sleep(60)  # Sleep longer when inactive
                continue

            expiring_indexes = expiry_calendar.get_today_expiry_indexes()
            if not is_market_hours() or not expiring_indexes:
                time.sleep(300) # Wait for market to open or for an expiry day
                continue

            logging.info("Running trading logic cycle...")
            for index_name in expiring_indexes:
                logging.info(f"--- Analyzing {index_name} ---")
                oi_data = oi_analyzer.get_complete_oi_data(index_name)
                if oi_data:
                    db.save_oi_data(index_name, oi_data)
                    logging.info(f"[{index_name}] PCR: {oi_data['pcr']:.2f}, Max Pain: {oi_data['max_pain']}")
                    # Build message
                msg = (
                    f"📈 <b>OI Update — {index_name}</b>\n"
                    f"📊 PCR: {oi_data['pcr']:.2f}\n"
                    f"🎯 Max Pain: {oi_data['max_pain']}\n"
                    f"🔷 CE OI: {oi_data['total_ce_oi']:,}\n"
                    f"🔶 PE OI: {oi_data['total_pe_oi']:,}\n"
                    f"⏰ {datetime.now().strftime('%d-%b-%Y %H:%M')}"
                )

                # Optional basic bias signal
                if oi_data['pcr'] > 1.2:
                    msg += "\n\n🔻 Bias: Bearish (PE > CE)"
                elif oi_data['pcr'] < 0.8:
                    msg += "\n\n🔺 Bias: Bullish (CE > PE)"

                # Send to approved users
                for user_id in APPROVED_USERS:
                    try:
                        bot.send_message(user_id, msg, parse_mode='HTML')
                    except Exception as e:
                        logging.error(f"Failed to send OI message to {user_id}: {e}", exc_info=True)
                else:
                    logging.warning(f"Could not retrieve OI data for {index_name}")
            time.sleep(LOOP_SLEEP_SECONDS) # Sleep before next cycle
        except Exception as e:
            logging.error(f"FATAL ERROR in main trading loop: {e}", exc_info=True)
            time.sleep(300) # Avoid busy-looping on fatal error
# =====================
# Expiry Calendar Manager
# =====================
class ExpiryCalendarManager:
    def __init__(self, index_config: 'IndexConfig'):
        # self.today_expiries is now a local variable in get_today_expiry_indexes
        self.index_config = index_config
        self.weekday_map = {
            'monday': 0,
            'tuesday': 1,
            'wednesday': 2,
            'thursday': 3,
            'friday': 4,
            'saturday': 5,
            'sunday': 6
        }

    def get_today_expiry_indexes(self):
        today_expiries = []
        today = datetime.now().date()
        today_weekday = today.weekday()

        for index, expiry_info in self.index_config.indexes.items():
            if index in self.index_config.tracked_indexes and self.is_expiry_today(expiry_info, today, today_weekday):
                today_expiries.append(index)

        return today_expiries

    def is_expiry_today(self, expiry_info, today, today_weekday):
        expiry_type = expiry_info['expiry_type']
        expiry_day = expiry_info['expiry_day']
        target_weekday = self.weekday_map[expiry_day.lower()]
        
        if today_weekday != target_weekday:
            return False
            
        if expiry_type == 'weekly':
            return True
        elif expiry_type == 'monthly':
            # A day is the last of its kind in a month if adding 7 days moves it to the next month.
            return today.month != (today + timedelta(days=7)).month
        return False

    def get_last_weekday(self, year, month, weekday_num):
        """Gets the last given weekday of a given month and year."""
        # Get the last day of the month
        last_day_of_month = calendar.monthrange(year, month)[1]
        date = datetime(year, month, last_day_of_month)
        
        # Go back from the last day to find the target weekday
        offset = (date.weekday() - weekday_num + 7) % 7
        return date - timedelta(days=offset)

    def get_next_expiry_date(self, index):
        today = datetime.now().date()
        today_weekday = today.weekday()

        expiry_info = self.index_config.indexes.get(index, {})
        expiry_day = expiry_info.get('expiry_day', 'thursday')
        target_weekday = self.weekday_map[expiry_day.lower()]

        days_until_expiry = (target_weekday - today_weekday) % 7
        if days_until_expiry == 0:
            if datetime.now().time() < dt_time(15, 30):
                return today
            else:
                days_until_expiry = 7

        next_expiry = today + timedelta(days=days_until_expiry)

        if expiry_info.get('expiry_type') == 'monthly':
            next_month = next_expiry.month
            next_year = next_expiry.year
            last_weekday = self.get_last_weekday(next_year, next_month, target_weekday)
            return last_weekday.date()

        return next_expiry

# =====================
# Index Configuration
# =====================
class IndexConfig:
    def __init__(self):
        self.indexes = {
            'NIFTY': {
                'lot_size': 75,
                'strike_interval': 50, 
                'symbol': 'NIFTY',
                'expiry_type': 'weekly', # Actual: Thursday
                'expiry_day': 'thursday'
            },
            'BANKNIFTY': {
                'lot_size': 15, # Updated Lot Size
                'strike_interval': 100, 
                'symbol': 'BANKNIFTY',
                'expiry_type': 'weekly', # Actual: Wednesday
                'expiry_day': 'wednesday'
            },
            'FINNIFTY': {
                'lot_size': 40, # Updated Lot Size
                'strike_interval': 50, 
                'symbol': 'FINNIFTY',
                'expiry_type': 'weekly', # Actual: Tuesday
                'expiry_day': 'tuesday'
            },
            'SENSEX': {
                'lot_size': 10, # Updated Lot Size
                'strike_interval': 100, 
                'symbol': 'SENSEX',
                'expiry_type': 'weekly', # Actual: Friday
                'expiry_day': 'friday'
            }
        }
        self.tracked_indexes = os.getenv('TRACKED_INDEXES', 'NIFTY,BANKNIFTY,FINNIFTY,SENSEX').split(',')

# =====================
# OI Data Analysis
# =====================
class AdvancedOIAnalysis:
    def __init__(self):
        pass
        
    def get_complete_oi_data(self, symbol):
        nse_symbol = self.get_nse_symbol(symbol)
        data = nse_manager.get_option_chain(nse_symbol)
        
        if not data:
            return None
            
        return self.analyze_oi_data(data, symbol)
    
    def get_nse_symbol(self, index):
        nse_symbols = {
            'NIFTY': 'NIFTY',
            'BANKNIFTY': 'BANKNIFTY',
            'FINNIFTY': 'NIFTYFIN', 
            'SENSEX': 'SENSEX'
        }
        return nse_symbols.get(index, index)
    
    def analyze_oi_data(self, data, symbol):
        try:
            if 'records' not in data or 'filtered' not in data:
                logging.error(f"❌ Invalid data structure for {symbol}")
                return None
            
            records = data['records']
            filtered_data = data['filtered']['data']
            
            total_ce_oi = records.get('CE', {}).get('totOI', 0)
            total_pe_oi = records.get('PE', {}).get('totOI', 0)
            
            pcr_ratio = total_pe_oi / total_ce_oi if total_ce_oi > 0 else 0
            max_pain = self.calculate_max_pain(filtered_data)
            
            return {
                'pcr': pcr_ratio,
                'max_pain': max_pain,
                'total_ce_oi': total_ce_oi,
                'total_pe_oi': total_pe_oi,
                'timestamp': datetime.now().isoformat()
            }
            
        except Exception as e:
            logging.error(f"❌ OI analysis failed for {symbol}: {e}", exc_info=True)
            return None
    
    def calculate_max_pain(self, data):
        """
        Calculates the max pain strike price in an optimized way (O(N log N)).
        Max Pain is the strike price at which option writers incur the minimum
        loss. It's the price where the total value of outstanding options
        (puts and calls) is the lowest on expiry.
        """
        try:
            # 1. Create a map of strike -> {oi_ce, oi_pe} and get sorted strikes
            oi_data = {}
            for item in data:
                if isinstance(item, dict) and 'strikePrice' in item:
                    strike = item['strikePrice']
                    oi_data[strike] = {
                        'oi_ce': item.get('CE', {}).get('openInterest', 0),
                        'oi_pe': item.get('PE', {}).get('openInterest', 0)
                    }
            
            strikes = sorted(oi_data.keys())
            if not strikes:
                return 0

            # 2. Pre-calculate cumulative OI
            # Cumulative Call OI for strikes less than current
            cum_oi_ce = {strikes[0]: 0}
            running_ce_oi = 0
            for i in range(len(strikes) - 1):
                running_ce_oi += oi_data[strikes[i]]['oi_ce']
                cum_oi_ce[strikes[i+1]] = running_ce_oi

            # Cumulative Put OI for strikes greater than current
            cum_oi_pe = {strikes[-1]: 0}
            running_pe_oi = 0
            for i in range(len(strikes) - 1, 0, -1):
                running_pe_oi += oi_data[strikes[i]]['oi_pe']
                cum_oi_pe[strikes[i-1]] = running_pe_oi

            # 3. Calculate initial pain for the lowest strike
            first_strike = strikes[0]
            current_pain = 0
            for strike, oi in oi_data.items():
                if strike > first_strike:
                    current_pain += (strike - first_strike) * oi['oi_pe']
            
            min_pain = current_pain
            max_pain_strike = first_strike

            # 4. Iterate through strikes and calculate pain incrementally
            for i in range(1, len(strikes)):
                prev_strike = strikes[i-1]
                current_strike = strikes[i]
                strike_diff = current_strike - prev_strike
                
                # Update pain based on the change from the previous strike
                current_pain += strike_diff * (cum_oi_ce[current_strike] - cum_oi_pe[prev_strike])

                if current_pain < min_pain:
                    min_pain = current_pain
                    max_pain_strike = current_strike
            
            return max_pain_strike

        except Exception as e:
            logging.error(f"❌ Max pain calculation failed: {e}", exc_info=True)
            return 0 # Return 0 or a sensible default on failure

# =====================
# Initialize Components
# =====================
db = DatabaseManager(DB_PATH)
storage_manager = CloudStorageManager(BUCKET_NAME)
nse_manager = NSEAPIManager()
kotak_manager = KotakAPIManager(KOTAK_CLIENT_ID, KOTAK_CONSUMER_KEY, KOTAK_SECRET)
index_config = IndexConfig()
expiry_calendar = ExpiryCalendarManager(index_config)
oi_analyzer = AdvancedOIAnalysis()

# =====================
# Telegram Commands
# =====================
def is_approved_user(user_id):
    return user_id in APPROVED_USERS

@bot.message_handler(commands=['start'])
def cmd_start(message):
    if not is_approved_user(message.from_user.id):
        return
    set_bot_state(True)
    bot.reply_to(message, "✅ TRAD system started manually")

@bot.message_handler(commands=['stop'])
def cmd_stop(message):
    if not is_approved_user(message.from_user.id):
        return
    set_bot_state(False)
    bot.reply_to(message, "🛑 TRAD system stopped manually")

@bot.message_handler(commands=['status'])
def cmd_status(message):
    is_active = db.get_bot_state()
    status = "🟢 Running" if is_active else "🔴 Stopped"
    bot.reply_to(message, f"📊 System Status: {status}")

@bot.message_handler(commands=['logs'])
def cmd_logs(message):
    if not is_approved_user(message.from_user.id):
        return
    try:
        rows = db.read_logs(limit=15)
        if not rows:
            bot.reply_to(message, "⚠️ No logs yet.")
            return
        logs_text = "\n".join([f"<code>{r[0]}</code> - {r[1]}" for r in rows])
        bot.reply_to(message, f"📝 <b>Last 15 Logs:</b>\n{logs_text}", parse_mode='HTML')
    except Exception as e:
        bot.reply_to(message, f"❌ Error reading logs: {e}")

@bot.message_handler(commands=['expiry_info'])
def cmd_expiry_info(message):
    if not is_approved_user(message.from_user.id):
        return
        
    today = datetime.now()
    response = "📅 <b>EXPIRY INFORMATION</b>\n\n"
    
    for index in index_config.tracked_indexes:
        index_data = index_config.indexes[index]
        expiry_date = expiry_calendar.get_next_expiry_date(index)
        is_today_expiry = expiry_date == today.date()
        
        response += f"🎯 <b>{index}</b>\n"
        response += f"📦 Lot Size: {index_data['lot_size']}\n"
        response += f"📅 Next Expiry: {expiry_date.strftime('%d-%b-%Y')}\n"
        response += f"🔄 Expiry Type: {index_data['expiry_type'].upper()}\n"
        response += f"📆 Expiry Day: {index_data['expiry_day'].upper()}\n"
        response += f"✅ Today Expiry: {'YES' if is_today_expiry else 'NO'}\n\n"
    
    current_expiries = expiry_calendar.get_today_expiry_indexes()
    response += f"📊 <b>TODAY'S EXPIRIES:</b> {', '.join(current_expiries) if current_expiries else 'NONE'}\n"
    response += f"⏰ Updated: {today.strftime('%d-%b-%Y %H:%M')}"
    
    bot.reply_to(message, response, parse_mode='HTML')

@bot.message_handler(commands=['market_data'])
def cmd_market_data(message):
    if not is_approved_user(message.from_user.id):
        return
        
    response = "📊 <b>LIVE MARKET DATA</b>\n\n"
    
    nse_symbols = {'NIFTY': 'NIFTY', 'BANKNIFTY': 'BANKNIFTY', 'FINNIFTY': 'NIFTYFIN', 'SENSEX': 'SENSEX'}
    
    for index in index_config.tracked_indexes:
        nse_symbol = nse_symbols.get(index)
        index_data = nse_manager.get_index_data(nse_symbol)
        
        if index_data:
            response += f"🎯 <b>{index}</b>\n"
            response += f"💰 Price: ₹{index_data['last_price']:,.2f}\n"
            response += f"📈 Change: {index_data['change']:+,.2f} ({index_data['p_change']:+,.2f}%)\n"
            response += f"📊 Open: ₹{index_data['open']:,.2f}\n"
            response += f"🔼 High: ₹{index_data['high']:,.2f}\n"
            response += f"🔽 Low: ₹{index_data['low']:,.2f}\n\n"
        else:
            response += f"❌ <b>{index}</b>: Data not available\n\n"
    
    response += f"⏰ {datetime.now().strftime('%d-%b-%Y %H:%M')}"
    bot.reply_to(message, response, parse_mode='HTML')

@bot.message_handler(commands=['oi_data'])
def cmd_oi_data(message):
    if not is_approved_user(message.from_user.id):
        return
        
    response = "📈 <b>OPEN INTEREST DATA</b>\n\n"
    for index in index_config.tracked_indexes:
        oi_data = oi_analyzer.get_complete_oi_data(index)
        
        if oi_data:
            response += f"🎯 <b>{index}</b>\n"
            response += f"📊 PCR Ratio: {oi_data['pcr']:.2f}\n"
            response += f"🎯 Max Pain: {oi_data['max_pain']:,.0f}\n"
            response += f"🔷 CE OI: {oi_data['total_ce_oi']:,.0f}\n"
            response += f"🔶 PE OI: {oi_data['total_pe_oi']:,.0f}\n\n"
        else:
            response += f"❌ <b>{index}</b>: OI data not available\n\n"
    
    response += f"⏰ {datetime.now().strftime('%d-%b-%Y %H:%M')}"
    bot.reply_to(message, response, parse_mode='HTML')

@bot.message_handler(commands=['fetch_ohlc'])
def cmd_fetch_ohlc(message):
    if not is_approved_user(message.from_user.id):
        return
    
    try:
        symbol = message.text.split()[1].upper()
    except IndexError:
        bot.reply_to(message, "Please provide a symbol. Usage: /fetch_ohlc NIFTY")
        return

    bot.reply_to(message, f"Fetching mock OHLC data for {symbol}...")
    ohlc_data = kotak_manager.get_historical_data(symbol)
    
    if ohlc_data:
        # Send as a document if it's too long for a Telegram message
        if len(ohlc_data) > 4096:
            try:
                with open(f"/tmp/{symbol}_ohlc.txt", "w", encoding="utf-8") as f:
                    f.write(ohlc_data)
                with open(f"/tmp/{symbol}_ohlc.txt", "rb") as f:
                    bot.send_document(message.chat.id, f, caption=f"Mock OHLC data for {symbol}")
            except Exception as e:
                logging.error(f"Failed to send OHLC data as document: {e}")
                bot.reply_to(message, "Failed to send data as a file.")
        else:
            bot.reply_to(message, f"<pre>{ohlc_data}</pre>", parse_mode='HTML')
    else:
        bot.reply_to(message, f"❌ Could not fetch mock OHLC data for {symbol}.")

@bot.message_handler(commands=['nse_test'])
def cmd_nse_test(message):
    if not is_approved_user(message.from_user.id):
        return
        
    test_data = nse_manager.get_index_data('NIFTY')
    if test_data:
        bot.reply_to(message, "✅ NSE API is working properly!")
    else:
        bot.reply_to(message, "❌ NSE API connection failed!")

@bot.message_handler(commands=['kotak_test'])
def cmd_kotak_test(message):
    if not is_approved_user(message.from_user.id):
        return
        
    if kotak_manager.authenticate():
        bot.reply_to(message, "✅ Kotak API mock authentication is successful!")
    else:
        bot.reply_to(message, "❌ Kotak API credentials are not configured. Please set KOTAK_CLIENT_ID, KOTAK_CONSUMER_KEY, and KOTAK_SECRET in your .env file.")

# =====================
# Flask Routes
# =====================
@app.route(f"/{TELEGRAM_TOKEN}", methods=["POST"])
def telegram_webhook():
    json_str = request.get_data().decode("UTF-8")
    update = telebot.types.Update.de_json(json_str)
    bot.process_new_updates([update])
    return "OK", 200

@app.route("/")
def home():
    return "TRAD Bot with Advanced Strategy is running!", 200

@app.route("/system-status")
def system_status():
    status = {
        'bot_active': db.get_bot_state(),
        'expiries_today': expiry_calendar.get_today_expiry_indexes(),
        'market_hours': is_market_hours(),
        'nse_connected': nse_manager.cookies is not None
    }
    return jsonify(status)
# =====================
# Telegram Webhook Route
# =====================
@app.route('/webhook', methods=['POST'])
def telegram_webhook():
    try:
        # Telegram se data receive karo
        data = request.get_json()
        logging.info(f"Received Telegram webhook data: {data}")
        
        # Message extract karo
        message = data['message']
        chat_id = message['chat']['id']
        text = message.get('text', '')
        
        # Logs mein dikhao
        logging.info(f"Message from {chat_id}: {text}")
        
        # Simple reply logic
        if text.startswith('/'):
            if text == '/start':
                reply_text = "🚀 Hello Bhai! Main live ho gaya hu!"
            elif text == '/hello':
                reply_text = "Namaste Bhai! Kaise ho?"
            elif text == '/status':
                reply_text = "✅ Bot is running on Render!"
            else:
                reply_text = f"🤖 Main samjha nahi: {text}"
            
            # Reply bhejo
            TELEGRAM_URL = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"
            requests.post(f"{TELEGRAM_URL}/sendMessage", json={
                'chat_id': chat_id,
                'text': reply_text
            })
        
        return 'OK'
    
    except Exception as e:
        logging.error(f"Webhook error: {str(e)}")
        return 'ERROR'

# =====================
# Main Application
# =====================
if __name__ == '__main__':
    # Download existing database
    storage_manager.download_db()
    
    # Test NSE connection on startup
    logging.info("Testing NSE API connection...")
    if nse_manager.get_nse_cookies():
        logging.info("✅ NSE API connected successfully")
    else:
        logging.warning("❌ NSE API connection failed on startup")

    # Authenticate with Kotak API on startup
    logging.info("Authenticating with Kotak API...")
    kotak_manager.authenticate()

    # Log current information
    current_expiries = expiry_calendar.get_today_expiry_indexes()
    logging.info(f"Today's expiries: {current_expiries}")
    
    for index in index_config.tracked_indexes:
        index_data = index_config.indexes[index]
        logging.info(f"{index}: Lot={index_data['lot_size']}, {index_data['expiry_type']} {index_data['expiry_day']}")
    
    WEBHOOK_URL = os.getenv("WEBHOOK_URL")
    if not WEBHOOK_URL:
        raise ValueError("Missing required environment variable: WEBHOOK_URL")

    # Start background threads
    scheduler_thread = Thread(target=run_scheduled_jobs, daemon=True)
    scheduler_thread.start()

    trading_loop_thread = Thread(target=main_trading_loop, daemon=True)
    trading_loop_thread.start()

    # Set webhook and start
    bot.remove_webhook()
    time.sleep(1)
    bot.set_webhook(url=f"{WEBHOOK_URL}/{TELEGRAM_TOKEN}")

    # =====================
    # Additional Telegram Webhook Setup
    # =====================
    # Flask webhook for direct Telegram messages
    FLASK_WEBHOOK_URL = f"https://trad-bot-assist.onrender.com/webhook"
    telegram_api_url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/setWebhook"
    response = requests.get(f"{telegram_api_url}?url={FLASK_WEBHOOK_URL}")
    logging.info(f"Telegram webhook setup response: {response.json()}")

    app.run(host='0.0.0.0', port=int(os.environ.get('PORT', 8080)))
