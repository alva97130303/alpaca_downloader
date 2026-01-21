import os
import csv
import sys
import logging
from datetime import datetime, date
from typing import List, Dict, Optional
from decimal import Decimal
from zoneinfo import ZoneInfo
import argparse

from dotenv import load_dotenv
from alpaca.trading.client import TradingClient
from alpaca.trading.requests import GetOptionContractsRequest
from alpaca.trading.enums import AssetStatus
from alpaca.data.historical.option import OptionHistoricalDataClient
from alpaca.data.requests import OptionSnapshotRequest
from alpaca.data.enums import OptionsFeed

# Configure logging
log_filename = f"alpaca_options_gex_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_filename, encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)

class AlpacaOptionsGex:
    def __init__(self):
        load_dotenv()
        self.api_key = os.getenv("ALPACA_API_KEY")
        self.api_secret = os.getenv("ALPACA_API_SECRET")
        
        if not self.api_key or not self.api_secret:
            raise ValueError("Missing ALPACA_API_KEY or ALPACA_API_SECRET in environment variables.")
            
        self.trading_client = TradingClient(self.api_key, self.api_secret, paper=True) # Default to paper, but keys decide
        self.data_client = OptionHistoricalDataClient(self.api_key, self.api_secret)

    def get_nearest_expiration_contracts(self, symbol: str) -> tuple[date, List]:
        """
        Fetches all active option contracts for the symbol and filters for the nearest expiration (0DTE or next).
        Returns the expiration date and the list of contracts.
        """
        logging.info(f"Fetching option contracts for {symbol}...")
        
        # Fetch active contracts
        # Note: This might take a moment if there are many contracts.
        # We request active contracts to reduce the payload.
        req = GetOptionContractsRequest(
            underlying_symbols=[symbol],
            status=AssetStatus.ACTIVE,
            limit=10000 # Try to get as many as possible, though pagination might be needed if SDK doesn't auto-paginate
        )
        
        # alpaca-py's get_option_contracts might return a response object with 'option_contracts'
        # or a list depending on the version. We'll handle the response.
        response = self.trading_client.get_option_contracts(req)
        
        contracts = []
        if hasattr(response, 'option_contracts'):
            contracts = response.option_contracts
        else:
            contracts = response # Assume it's a list or iterable

        if not contracts:
            raise ValueError(f"No active option contracts found for {symbol}")

        # Find nearest expiration
        today = datetime.now(ZoneInfo("America/New_York")).date()
        expirations = set()
        
        for contract in contracts:
            # contract.expiration_date might be a string or date object
            exp_date = contract.expiration_date
            if isinstance(exp_date, str):
                exp_date = datetime.strptime(exp_date, "%Y-%m-%d").date()
            
            if exp_date >= today:
                expirations.add(exp_date)
        
        if not expirations:
            raise ValueError(f"No future expiration dates found for {symbol}")
            
        nearest_expiration = min(expirations)
        logging.info(f"Nearest expiration date: {nearest_expiration}")
        
        # Filter contracts for this expiration
        target_contracts = []
        for contract in contracts:
            exp_date = contract.expiration_date
            if isinstance(exp_date, str):
                exp_date = datetime.strptime(exp_date, "%Y-%m-%d").date()
                
            if exp_date == nearest_expiration:
                target_contracts.append(contract)
                
        return nearest_expiration, target_contracts

    def get_gex_data(self, symbol: str) -> str:
        """
        Main workflow: Get contracts, fetch snapshots, calculate GEX, save to CSV.
        """
        try:
            expiration, contracts = self.get_nearest_expiration_contracts(symbol)
        except Exception as e:
            logging.error(f"Error fetching contracts: {e}")
            return ""

        logging.info(f"Found {len(contracts)} contracts for expiration {expiration}. Fetching snapshots...")
        
        # Extract option symbols
        option_symbols = [c.symbol for c in contracts]
        
        # Fetch snapshots
        # We use OPRA feed as requested
        # Batch requests to avoid "symbol limit is 100" error
        snapshots = {}
        batch_size = 100
        
        for i in range(0, len(option_symbols), batch_size):
            batch = option_symbols[i:i + batch_size]
            logging.info(f"Fetching snapshots for batch {i // batch_size + 1} ({len(batch)} symbols)...")
            
            req = OptionSnapshotRequest(
                symbol_or_symbols=batch,
                feed=OptionsFeed.OPRA
            )
            
            try:
                batch_snapshots = self.data_client.get_option_snapshot(req)
                snapshots.update(batch_snapshots)
            except Exception as e:
                logging.error(f"Error fetching snapshots for batch starting at index {i}: {e}")
        
        # Process data
        # Structure: strike -> {call: {oi, gamma}, put: {oi, gamma}}
        data_by_strike = {}

        logging.info(f"snapshots: {snapshots}")
        
        for contract in contracts:
            logging.info(f"contract: {contract}")
            strike = float(contract.strike_price)
            type_ = contract.type # 'call' or 'put'
            
            if strike not in data_by_strike:
                data_by_strike[strike] = {
                    'call_oi': 0, 'call_gamma': 0.0,
                    'put_oi': 0, 'put_gamma': 0.0
                }
            
            # Get snapshot for this contract
            snapshot = snapshots.get(contract.symbol)
            logging.info(f"snapshot: {snapshot}")
            if not snapshot:
                logging.warning(f"snapshot not found for {contract.symbol}")
                continue
                
            # Extract OI and Gamma
            # Snapshot might not have open_interest, try contract
            oi = getattr(snapshot, 'open_interest', None)
            if oi is None:
                # Try to get from contract
                oi = getattr(contract, 'open_interest', 0)
                if oi is None:
                    oi = 0
            
            gamma = 0.0
            if snapshot.greeks and snapshot.greeks.gamma is not None:
                gamma = float(snapshot.greeks.gamma)
            else:
                # Try to get from contract if available (unlikely but possible)
                if hasattr(contract, 'greeks') and contract.greeks and contract.greeks.gamma is not None:
                    gamma = float(contract.greeks.gamma)
                else:
                    # Log once if greeks are missing
                    if not hasattr(self, '_logged_missing_greeks'):
                        logging.warning(f"Greeks missing for {contract.symbol}. GEX will be 0.")
                        self._logged_missing_greeks = True
            
            if type_ == 'call':
                data_by_strike[strike]['call_oi'] = float(oi)
                data_by_strike[strike]['call_gamma'] = gamma
            elif type_ == 'put':
                data_by_strike[strike]['put_oi'] = float(oi)
                data_by_strike[strike]['put_gamma'] = gamma
            


        # Calculate GEX and prepare rows
        rows = []
        for strike in sorted(data_by_strike.keys()):
            d = data_by_strike[strike]
            
            call_oi = d['call_oi']
            call_gamma = d['call_gamma']
            put_oi = d['put_oi']
            put_gamma = d['put_gamma']
            
            # Formulas:
            # Call GEX = gamma * open_interest * 100
            # Put GEX = -1 * gamma * open_interest * 100
            call_gex = call_gamma * call_oi * 100
            put_gex = -1 * put_gamma * put_oi * 100
            total_gex = call_gex + put_gex
            magnet_strength = abs(total_gex)
            
            rows.append({
                'strike': strike,
                'call_oi': call_oi,
                'call_gamma': call_gamma,
                'put_oi': put_oi,
                'put_gamma': put_gamma,
                'call_gex': call_gex,
                'put_gex': put_gex,
                'total_gex': total_gex,
                '磁力強度': magnet_strength
            })
            
        # Write to CSV
        filename = f"{symbol}_gex_{expiration}.csv"
        fieldnames = ['strike', 'call_oi', 'call_gamma', 'put_oi', 'put_gamma', 'call_gex', 'put_gex', 'total_gex', '磁力強度']
        
        with open(filename, 'w', newline='', encoding='utf-8-sig') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
            
        logging.info(f"Successfully saved GEX data to {filename}")
        return filename

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Calculate GEX for a stock's nearest option expiration.")
    parser.add_argument("symbol", type=str, help="Stock symbol (e.g., SPY, AAPL)")
    args = parser.parse_args()
    
    client = AlpacaOptionsGex()
    client.get_gex_data(args.symbol.upper())
