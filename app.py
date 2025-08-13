from flask import Flask, render_template
from flask_socketio import SocketIO
import aiohttp
import asyncio
import async_timeout
from cachetools import TTLCache
import logging
from ratelimit import limits, sleep_and_retry
import time
from typing import Dict, Optional
import statistics

# ตั้งค่า logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler("crypto_price.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

app = Flask(__name__)
app.config['SECRET_KEY'] = 'your-secret-key'
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='gevent')

# Cache เก็บผลลัพธ์ API (TTL 60 วินาที)
cache = TTLCache(maxsize=100, ttl=60)

# รายชื่อ 30 กระดานซื้อขายและ URL API สำหรับ BTC และ ETH
EXCHANGES = [
    {
        "name": "Binance",
        "urls": {
            "BTC": "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT",
            "ETH": "https://api.binance.com/api/v3/ticker/price?symbol=ETHUSDT"
        }
    },
    {
        "name": "Coinbase",
        "urls": {
            "BTC": "https://api.pro.coinbase.com/products/BTC-USD/ticker",
            "ETH": "https://api.pro.coinbase.com/products/ETH-USD/ticker"
        }
    },
    {
        "name": "Bitkub",
        "urls": {
            "BTC": "https://api.bitkub.com/api/market/ticker?sym=THB_BTC",
            "ETH": "https://api.bitkub.com/api/market/ticker?sym=THB_ETH"
        }
    },
    {
        "name": "Kraken",
        "urls": {
            "BTC": "https://api.kraken.com/0/public/Ticker?pair=XBTUSD",
            "ETH": "https://api.kraken.com/0/public/Ticker?pair=ETHUSD"
        }
    },
    {
        "name": "Bitfinex",
        "urls": {
            "BTC": "https://api-pub.bitfinex.com/v2/ticker/tBTCUSD",
            "ETH": "https://api-pub.bitfinex.com/v2/ticker/tETHUSD"
        }
    },
    {
        "name": "KuCoin",
        "urls": {
            "BTC": "https://api.kucoin.com/api/v1/market/orderbook/level1?symbol=BTC-USDT",
            "ETH": "https://api.kucoin.com/api/v1/market/orderbook/level1?symbol=ETH-USDT"
        }
    },
    {
        "name": "OKX",
        "urls": {
            "BTC": "https://www.okx.com/api/v5/public/ticker?instId=BTC-USDT",
            "ETH": "https://www.okx.com/api/v5/public/ticker?instId=ETH-USDT"
        }
    },
    {
        "name": "Huobi",
        "urls": {
            "BTC": "https://api.huobi.pro/market/detail/merged?symbol=btcusdt",
            "ETH": "https://api.huobi.pro/market/detail/merged?symbol=ethusdt"
        }
    },
    {
        "name": "Gate.io",
        "urls": {
            "BTC": "https://api.gateio.ws/api/v4/spot/tickers?currency_pair=BTC_USDT",
            "ETH": "https://api.gateio.ws/api/v4/spot/tickers?currency_pair=ETH_USDT"
        }
    },
    {
        "name": "Bitstamp",
        "urls": {
            "BTC": "https://www.bitstamp.net/api/v2/ticker/btcusd/",
            "ETH": "https://www.bitstamp.net/api/v2/ticker/ethusd/"
        }
    },
    {
        "name": "Gemini",
        "urls": {
            "BTC": "https://api.gemini.com/v1/pubticker/btcusd",
            "ETH": "https://api.gemini.com/v1/pubticker/ethusd"
        }
    },
    {
        "name": "Bittrex",
        "urls": {
            "BTC": "https://api.bittrex.com/v3/markets/BTC-USDT/ticker",
            "ETH": "https://api.bittrex.com/v3/markets/ETH-USDT/ticker"
        }
    },
    {
        "name": "Upbit",
        "urls": {
            "BTC": "https://api.upbit.com/v1/ticker?markets=KRW-BTC",
            "ETH": "https://api.upbit.com/v1/ticker?markets=KRW-ETH"
        }
    },
    {
        "name": "Bithumb",
        "urls": {
            "BTC": "https://api.bithumb.com/public/ticker/BTC_KRW",
            "ETH": "https://api.bithumb.com/public/ticker/ETH_KRW"
        }
    },
    {
        "name": "Coinone",
        "urls": {
            "BTC": "https://api.coinone.co.kr/public/v2/ticker_new/KRW/BTC",
            "ETH": "https://api.coinone.co.kr/public/v2/ticker_new/KRW/ETH"
        }
    },
    {
        "name": "BitFlyer",
        "urls": {
            "BTC": "https://api.bitflyer.com/v1/ticker?product_code=BTC_JPY",
            "ETH": "https://api.bitflyer.com/v1/ticker?product_code=ETH_JPY"
        }
    },
    {
        "name": "BitMEX",
        "urls": {
            "BTC": "https://www.bitmex.com/api/v1/instrument/active?symbol=XBTUSD",
            "ETH": "https://www.bitmex.com/api/v1/instrument/active?symbol=ETHUSD"
        }
    },
    {
        "name": "Deribit",
        "urls": {
            "BTC": "https://www.deribit.com/api/v2/public/ticker?instrument_name=BTC-PERPETUAL",
            "ETH": "https://www.deribit.com/api/v2/public/ticker?instrument_name=ETH-PERPETUAL"
        }
    },
    {
        "name": "Poloniex",
        "urls": {
            "BTC": "https://api.poloniex.com/markets/BTC_USDT/price",
            "ETH": "https://api.poloniex.com/markets/ETH_USDT/price"
        }
    },
    {
        "name": "HitBTC",
        "urls": {
            "BTC": "https://api.hitbtc.com/api/3/public/ticker/BTCUSDT",
            "ETH": "https://api.hitbtc.com/api/3/public/ticker/ETHUSDT"
        }
    },
    {
        "name": "Liquid",
        "urls": {
            "BTC": "https://api.liquid.com/products/5",
            "ETH": "https://api.liquid.com/products/27"
        }
    },
    {
        "name": "CEX.IO",
        "urls": {
            "BTC": "https://cex.io/api/ticker/BTC/USD",
            "ETH": "https://cex.io/api/ticker/ETH/USD"
        }
    },
    {
        "name": "EXMO",
        "urls": {
            "BTC": "https://api.exmo.com/v1.1/ticker",
            "ETH": "https://api.exmo.com/v1.1/ticker"
        }
    },
    {
        "name": "YoBit",
        "urls": {
            "BTC": "https://yobit.net/api/3/ticker/btc_usd",
            "ETH": "https://yobit.net/api/3/ticker/eth_usd"
        }
    },
    {
        "name": "LBank",
        "urls": {
            "BTC": "https://api.lbank.com/v2/ticker/price.do?symbol=btc_usdt",
            "ETH": "https://api.lbank.com/v2/ticker/price.do?symbol=eth_usdt"
        }
    },
    {
        "name": "CoinEx",
        "urls": {
            "BTC": "https://api.coinex.com/v1/market/ticker?market=BTCUSDT",
            "ETH": "https://api.coinex.com/v1/market/ticker?market=ETHUSDT"
        }
    },
    {
        "name": "Bybit",
        "urls": {
            "BTC": "https://api.bybit.com/v5/market/tickers?category=spot&symbol=BTCUSDT",
            "ETH": "https://api.bybit.com/v5/market/tickers?category=spot&symbol=ETHUSDT"
        }
    },
    {
        "name": "Binance US",
        "urls": {
            "BTC": "https://api.binance.us/api/v3/ticker/price?symbol=BTCUSD",
            "ETH": "https://api.binance.us/api/v3/ticker/price?symbol=ETHUSD"
        }
    },
    {
        "name": "Crypto.com",
        "urls": {
            "BTC": "https://api.crypto.com/v2/public/get-ticker?instrument_name=BTC_USDT",
            "ETH": "https://api.crypto.com/v2/public/get-ticker?instrument_name=ETH_USDT"
        }
    },
    {
        "name": "CoinGecko",
        "urls": {
            "BTC": "https://api.coingecko.com/api/v3/coins/bitcoin/tickers",
            "ETH": "https://api.coingecko.com/api/v3/coins/ethereum/tickers"
        }
    }
]

# Rate limit: 10 calls ต่อ 1 วินาทีต่อ exchange
CALLS = 10
PERIOD = 1

@sleep_and_retry
@limits(calls=CALLS, period=PERIOD)
async def fetch_price(session: aiohttp.ClientSession, exchange: Dict, coin: str) -> Dict:
    """
    ดึงราคาจาก exchange API สำหรับเหรียญที่ระบุ
    """
    cache_key = f"{exchange['name']}_{coin}"
    if cache_key in cache:
        logger.debug(f"Cache hit for {exchange['name']} ({coin})")
        return cache[cache_key]

    for attempt in range(3):
        try:
            async with async_timeout.timeout(5):
                async with session.get(exchange["urls"][coin]) as response:
                    if response.status != 200:
                        raise Exception(f"HTTP {response.status}")

                    content_type = response.headers.get('content-type', '')
                    if 'application/json' not in content_type:
                        raise ValueError(f"Unexpected content-type: {content_type}")

                    data = await response.json()
                    price = parse_price(exchange["name"], coin, data)
                    
                    if price is not None and not (1000 <= price <= 200000 if coin == "BTC" else 100 <= price <= 10000):
                        logger.warning(f"Unusual price for {exchange['name']} ({coin}): ${price}")
                        raise ValueError("Price out of expected range")

                    if price is None:
                        raise ValueError("Invalid price data")

                    result = {
                        "exchange": exchange["name"],
                        "coin": coin,
                        "price": price,
                        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                        "status": "success"
                    }
                    cache[cache_key] = result
                    logger.info(f"Fetched price from {exchange['name']} ({coin}): ${price:.2f}")
                    return result

        except Exception as e:
            logger.warning(f"Attempt {attempt + 1} failed for {exchange['name']} ({coin}): {str(e)}")
            if attempt == 2:
                if cache_key in cache:
                    logger.info(f"Falling back to cached data for {exchange['name']} ({coin})")
                    return cache[cache_key]
                result = {
                    "exchange": exchange["name"],
                    "coin": coin,
                    "price": None,
                    "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "status": "error",
                    "error": str(e)
                }
                cache[cache_key] = result
                return result
            await asyncio.sleep(1)

async def fetch_all_prices():
    """
    ดึงราคา BTC และ ETH จากทุก exchange และคำนวณ median
    """
    async with aiohttp.ClientSession() as session:
        tasks = []
        for exchange in EXCHANGES:
            tasks.append(fetch_price(session, exchange, "BTC"))
            tasks.append(fetch_price(session, exchange, "ETH"))
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # จัดกลุ่มข้อมูลตาม exchange
        price_data = {}
        btc_prices = []
        eth_prices = []
        
        for exchange in EXCHANGES:
            price_data[exchange["name"]] = {
                "exchange": exchange["name"],
                "btc_price": None,
                "eth_price": None,
                "btc_diff": None,
                "btc_diff_percent": None,
                "eth_diff": None,
                "eth_diff_percent": None,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                "status": "success",
                "error": None
            }
        
        for result in results:
            if isinstance(result, dict) and result.get("exchange"):
                exchange_name = result["exchange"]
                coin = result["coin"]
                if result["status"] == "success":
                    price_data[exchange_name][f"{coin.lower()}_price"] = result["price"]
                    if coin == "BTC":
                        btc_prices.append(result["price"])
                    else:
                        eth_prices.append(result["price"])
                else:
                    price_data[exchange_name]["status"] = "error"
                    price_data[exchange_name]["error"] = result["error"]
                price_data[exchange_name]["timestamp"] = result["timestamp"]
        
        # คำนวณ median
        btc_median = statistics.median(btc_prices) if btc_prices else None
        eth_median = statistics.median(eth_prices) if eth_prices else None
        
        # คำนวณความแตกต่างจาก median
        for exchange_name, data in price_data.items():
            if data["btc_price"] is not None and btc_median is not None:
                data["btc_diff"] = data["btc_price"] - btc_median
                data["btc_diff_percent"] = (data["btc_diff"] / btc_median * 100) if btc_median != 0 else 0
            if data["eth_price"] is not None and eth_median is not None:
                data["eth_diff"] = data["eth_price"] - eth_median
                data["eth_diff_percent"] = (data["eth_diff"] / eth_median * 100) if eth_median != 0 else 0
        
        return {
            "prices": list(price_data.values()),
            "btc_median": btc_median,
            "eth_median": eth_median
        }

def parse_price(exchange_name: str, coin: str, data: Dict) -> Optional[float]:
    """
    แยก logic การ parse ราคาสำหรับ BTC และ ETH
    """
    try:
        if exchange_name == "Binance":
            return float(data["price"])
        elif exchange_name == "Coinbase":
            return float(data["price"])
        elif exchange_name == "Bitkub":
            return float(data[f"THB_{coin}"]["last"]) / 32.5
        elif exchange_name == "Kraken":
            return float(data["result"][f"X{coin}ZUSD"]["c"][0])
        elif exchange_name == "Bitfinex":
            return float(data[6])
        elif exchange_name == "KuCoin":
            return float(data["data"]["price"])
        elif exchange_name == "OKX":
            return float(data["data"][0]["last"])
        elif exchange_name == "Huobi":
            return float(data["tick"]["close"])
        elif exchange_name == "Gate.io":
            return float(data[0]["last"])
        elif exchange_name == "Bitstamp":
            return float(data["last"])
        elif exchange_name == "Gemini":
            return float(data["last"])
        elif exchange_name == "Bittrex":
            return float(data["lastTradeRate"])
        elif exchange_name == "Upbit":
            return float(data[0]["trade_price"]) / 1300
        elif exchange_name == "Bithumb":
            return float(data["data"]["closing_price"]) / 1300
        elif exchange_name == "Coinone":
            return float(data["tickers"][0]["last"]) / 1300
        elif exchange_name == "BitFlyer":
            return float(data["ltp"]) / 150
        elif exchange_name == "BitMEX":
            return float(data[0]["lastPrice"])
        elif exchange_name == "Deribit":
            return float(data["result"]["last_price"])
        elif exchange_name == "Poloniex":
            return float(data["last"]) if "last" in data else None
        elif exchange_name == "HitBTC":
            return float(data["last"])
        elif exchange_name == "Liquid":
            return float(data["last_traded_price"])
        elif exchange_name == "CEX.IO":
            return float(data["last"])
        elif exchange_name == "EXMO":
            return float(data[f"{coin}_USD"]["last_trade"])
        elif exchange_name == "YoBit":
            return float(data[f"{coin.lower()}_usd"]["last"])
        elif exchange_name == "LBank":
            return float(data["data"]["ticker"]["latest"])
        elif exchange_name == "CoinEx":
            return float(data["data"]["ticker"]["last"])
        elif exchange_name == "Bybit":
            return float(data["result"]["list"][0]["lastPrice"])
        elif exchange_name == "Binance US":
            return float(data["price"])
        elif exchange_name == "Crypto.com":
            return float(data["result"]["data"][0]["a"])
        elif exchange_name == "CoinGecko":
            return float(data["tickers"][0]["last"])
        else:
            return None
    except (KeyError, TypeError, ValueError) as e:
        logger.error(f"Parse error for {exchange_name} ({coin}): {str(e)}")
        return None

def background_task():
    """
    Background task สำหรับอัปเดตราคาทุก 60 วินาที
    """
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    while True:
        try:
            result = loop.run_until_complete(fetch_all_prices())
            socketio.emit('price_update', result)
            logger.info("Sent price update to clients")
            socketio.sleep(60)
        except Exception as e:
            logger.error(f"Background task error: {str(e)}")
            socketio.sleep(60)

@app.route('/')
def index():
    return render_template('index.html')

@socketio.on('connect')
def handle_connect():
    logger.info("Client connected")

@socketio.on('disconnect')
def handle_disconnect():
    logger.info("Client disconnected")

if __name__ == '__main__':
    socketio.start_background_task(target=background_task)
    socketio.run(app, debug=False, host='0.0.0.0', port=5000)