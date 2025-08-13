# BTC & ETH Price Tracker

Real-time price tracking application for Bitcoin (BTC) and Ethereum (ETH) across multiple exchanges, built with Flask and SocketIO. The application fetches prices every 60 seconds, calculates the median price, and displays the price difference (in USD and percentage) for each exchange, with color-coded indicators (red for below median, green for above median).

## Features
- Fetches BTC and ETH prices from 30 exchanges using public APIs.
- Updates prices every 60 seconds with a countdown timer.
- Displays median prices for BTC and ETH.
- Shows price differences (USD and %) from the median, with color coding:
  - Red: Price below median
  - Green: Price at or above median
- Handles API errors gracefully with caching and retry mechanisms.
- Logs API requests and errors to `crypto_price.log`.

## Project Structure
