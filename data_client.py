# alpaca_data_client.py
from __future__ import annotations

import csv
import os
import json
from datetime import datetime, timezone
from typing import Iterable, Union
from zoneinfo import ZoneInfo

from alpaca.data.enums import DataFeed  # IEX / SIP / DELAYED_SIP / OTC / BOATS / OVERNIGHT ...
from alpaca.data.historical.stock import StockHistoricalDataClient
from alpaca.data.requests import StockTradesRequest
import logging
from dotenv import load_dotenv
import sys
from pathlib import Path
sys.path.append(str(Path(__file__).parent.parent.parent.parent))  # 調整路徑以指向專案根目錄

class AlpacaDataClient:
    """
    用 alpaca-py 的 StockHistoricalDataClient 取得歷史逐筆成交 (Trades) 並輸出 CSV。
    - trades 欄位依官方模型：timestamp/price/size/conditions/tape… 這裡只寫需要的四個欄位。
    - 支援單/多標的；feed 可指定 DataFeed.IEX / SIP 等。
    """

    @staticmethod
    def _normalize_condition_filter(raw_filter) -> set[str]:
        """
        接受 list/tuple/set 裡的元素為 int 或 str。
        - int 轉為對應字串（例 7 -> "7"）
        - str 去頭尾空白，保留大小寫與符號（例 'I', '4', '@', ' '）
        """
        codes = set()
        if not raw_filter:
            return codes
        for x in raw_filter:
            if isinstance(x, int):
                codes.add(str(x))
            elif isinstance(x, str):
                codes.add(x.strip())
        return codes

    def __init__(
        self,
        feed: Union[str, DataFeed] = DataFeed.IEX,
    ) -> None:
        self.alpaca_api_key = os.getenv("ALPACA_API_KEY")
        self.alpaca_api_secret = os.getenv("ALPACA_API_SECRET")
        if not self.alpaca_api_key or not self.alpaca_api_secret:
            logging.error("Missing ALPACA_API_KEY or ALPACA_API_SECRET in environment variables.")
        self.feed = feed
        self.client = StockHistoricalDataClient(self.alpaca_api_key, self.alpaca_api_secret)
        
        self.condition_filter = os.getenv('CONDITION_FILTER', None)
        if self.condition_filter:
            try:
                # 嘗試解析 JSON 字串 (如 ["4","7"...])
                parsed_filter = json.loads(self.condition_filter)
            except json.JSONDecodeError:
                # 若解析失敗，假設是逗號分隔字串或單純字串
                parsed_filter = self.condition_filter
        else:
            parsed_filter = []
            
        self._cond_blacklist_codes: set[str] = self._normalize_condition_filter(parsed_filter)
        print(self._cond_blacklist_codes)

    def fetch_trades_to_csv(
        self,
        symbols: Union[str, Iterable[str]],
        start: datetime,
        end: datetime,
        out_csv_path: str,
        append: bool = False,
        interval_seconds: int = 15,
    ) -> str:
        """
        抓取 symbols 在 [start, end) 的歷史成交，寫入 CSV。
        - start/end 請用「有時區」的 datetime（建議 UTC）；若是 naive，視為 UTC。
        - 若 append=True 則附加寫檔；否則覆寫並寫入表頭。
        回傳：輸出的 CSV 檔路徑
        """
        if isinstance(symbols, str):
            symbols = [symbols]

        # 統一為 UTC aware datetime（SDK 文件：naive 視為 UTC）
        def as_utc(dt: datetime) -> datetime:
            if dt.tzinfo is None:
                return dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)

        start_utc = as_utc(start)
        end_utc = as_utc(end)

        # 建請求物件（SDK 會自動分頁把整段資料取回）
        req = StockTradesRequest(
            symbol_or_symbols=list(symbols),
            start=start_utc,
            end=end_utc,
            feed=self.feed,
        )
        trade_set = self.client.get_stock_trades(req)  # 回傳 TradeSet 或 raw dict（預設為模型）:contentReference[oaicite:1]{index=1}

        # 準備寫 CSV
        need_header = not append or not os.path.exists(out_csv_path)
        mode = "a" if append else "w"
        with open(out_csv_path, mode, newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            if need_header:
                writer.writerow(["symbol", "tick_time_utc", "kbar_time", "price", "size", "conditions"])

            # TradeSet.data: Dict[symbol, List[Trade]]（Trade 有 timestamp/price/size/conditions）:contentReference[oaicite:2]{index=2}
            for sym, trades in trade_set.data.items():
                for t in trades:
                    if t.size < 100:
                        continue
                        
                    # 處理 conditions
                    conds = t.conditions or []
                    if not isinstance(conds, (list, tuple)):
                        conds = [str(conds)] if conds else []
                    
                    # 檢查是否有黑名單中的 condition
                    # if self._cond_blacklist_codes and any(c in self._cond_blacklist_codes for c in conds):
                    #     print(f"[Level 1] Skipping trade {t} due to condition {conds}")
                    #     continue

                    tick_time = t.timestamp.astimezone(ZoneInfo('America/New_York'))
                    # 計算15秒kbar時間（向下取整到最近的15秒）
                    kbar_time = tick_time.replace(second=(tick_time.second // interval_seconds) * interval_seconds, microsecond=0)
                    
                    writer.writerow([
                        sym,
                        tick_time.isoformat(),
                        kbar_time.isoformat(),
                        t.price,
                        t.size,
                        t.conditions
                    ])
        return out_csv_path

if __name__ == "__main__":
    load_dotenv()  # 載入 .env
    client = AlpacaDataClient(feed=DataFeed.SIP)  # 基本方案通常用 IEX；若有付費可改 SIP :contentReference[oaicite:4]{index=4}

    # 取美東 2025-10-22 的盤中 09:30–16:00，轉成 UTC
    start_et = datetime(2025, 3, 3, 9, 53, tzinfo=ZoneInfo("America/New_York"))
    end_et   = datetime(2025, 3, 3, 9, 55, tzinfo=ZoneInfo("America/New_York"))

    csv_path = client.fetch_trades_to_csv(
        symbols=["TQQQ"],
        start=start_et,
        end=end_et,
        out_csv_path="TQQQ_trades_all.csv",
        append=False,
        interval_seconds=15,
    )

    print(f"saved -> {csv_path}")
