# multiprocess_trades_downloader.py
from __future__ import annotations

import csv
import os
import multiprocessing as mp
from datetime import datetime, timezone, timedelta, time
from typing import List, Dict, Any
import pandas as pd
from zoneinfo import ZoneInfo
from concurrent.futures import ProcessPoolExecutor, as_completed
import logging
from dotenv import load_dotenv
import sys
from pathlib import Path
import ast

# 添加專案根目錄到路徑
sys.path.append(str(Path(__file__).parent.parent.parent.parent))

from data_client import AlpacaDataClient
from alpaca.data.enums import DataFeed

# 設置日誌
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(processName)s - %(levelname)s - %(message)s')

class OHLCVAggregator:
    """將trades數據聚合成OHLCV格式"""
    
    @staticmethod
    def aggregate_trades_to_ohlcv(trades_data: List[Dict[str, Any]], interval_seconds: int = 15) -> List[Dict[str, Any]]:
        """
        將trades數據聚合成OHLCV格式
        trades_data: List of dict with keys: symbol, tick_time_utc, kbar_15s_time, price, size, conditions
        interval_seconds: K線間隔秒數，預設15秒
        """
        # 按symbol和kbar時間分組
        grouped_data = {}
        
        for trade in trades_data:
            symbol = trade['symbol']
            tick_time_str = trade['tick_time_utc']
            
            # 解析tick時間並計算K線時間
            from datetime import datetime
            tick_time = datetime.fromisoformat(tick_time_str.replace('Z', '+00:00'))
            
            # 計算K線時間（向下取整到最近的interval_seconds）
            kbar_time = tick_time.replace(
                second=(tick_time.second // interval_seconds) * interval_seconds, 
                microsecond=0
            )
            
            price = float(trade['price'])
            size = int(float(trade['size']))  # 先轉為float再轉為int
            
            key = (symbol, kbar_time)
            if key not in grouped_data:
                grouped_data[key] = {
                    'symbol': symbol,
                    'datetime': kbar_time,
                    'prices': [],
                    'volumes': []
                }
            
            grouped_data[key]['prices'].append(price)
            grouped_data[key]['volumes'].append(size)
        
        # 計算OHLCV
        ohlcv_data = []
        for (symbol, kbar_time), data in grouped_data.items():
            prices = data['prices']
            volumes = data['volumes']
            
            ohlcv = {
                'datetime': kbar_time,
                'open': prices[0],
                'high': max(prices),
                'low': min(prices),
                'close': prices[-1],
                'volume': sum(volumes)
            }
            ohlcv_data.append(ohlcv)
        
        # 按時間排序
        ohlcv_data.sort(key=lambda x: x['datetime'])
        return ohlcv_data

def download_single_stock_trades(args: tuple) -> tuple[str, str, bool, float]:
    """
    下載單一股票的trades數據
    args: (symbol, start, end, output_dir, feed, cond_blacklist_codes, interval_seconds)
    返回: (symbol, output_path, success, download_time)
    """
    try:
        symbol, start, end, output_dir, feed, cond_blacklist_codes, interval_seconds = args
    except Exception as e:
        logging.error(f"解析參數失敗: {e}")
        return "UNKNOWN", "", False, 0.0
    
    try:
        import time
        download_start_time = time.time()
        
        # 創建輸出目錄
        os.makedirs(output_dir, exist_ok=True)
        
        # 初始化客戶端
        client = AlpacaDataClient(feed=feed)
        
        # 下載trades數據
        trades_csv_path = os.path.join(output_dir, f"{symbol}_trades.csv")
        client.fetch_trades_to_csv(
            symbols=[symbol],
            start=start,
            end=end,
            out_csv_path=trades_csv_path,
            append=False,
            interval_seconds=interval_seconds
        )
        
        download_end_time = time.time()
        download_time = download_end_time - download_start_time
        
        # 讀取trades數據並轉換為OHLCV
        trades_data = []
        with open(trades_csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                # 過濾tick - 只保留size >= 100的交易
                size = float(row['size'])
                if size < 100:
                    continue
                
                # 處理conditions過濾
                conditions = row.get('conditions', '')
                if conditions:
                    # 解析conditions字符串（可能是 "['@']" 或 "['@', 'F']" 格式）
                    conds = ast.literal_eval(conditions) if conditions else []
                    if not isinstance(conds, (list, tuple)):
                        conds = [str(conds)] if conds else []
                    
                    # 檢查是否有黑名單中的condition
                    if cond_blacklist_codes and any(c in cond_blacklist_codes for c in conds):
                        print(f"[Level 2] Skipping trade {row} due to condition {conds}")
                        continue
                
                trades_data.append(row)
        
        # 聚合為OHLCV
        ohlcv_data = OHLCVAggregator.aggregate_trades_to_ohlcv(trades_data, interval_seconds)
        
        # 保存OHLCV數據
        ohlcv_csv_path = os.path.join(output_dir, f"{symbol}_provider.csv")
        with open(ohlcv_csv_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(['datetime', 'open', 'high', 'low', 'close', 'volume'])
            
            for ohlcv in ohlcv_data:
                # 將datetime轉換為指定格式
                if isinstance(ohlcv['datetime'], str):
                    # 如果是字符串，先解析再格式化
                    from datetime import datetime
                    dt = datetime.fromisoformat(ohlcv['datetime'].replace('Z', '+00:00'))
                    formatted_datetime = dt.strftime('%Y-%m-%d %H:%M:%S')
                else:
                    # 如果是datetime對象，直接格式化
                    formatted_datetime = ohlcv['datetime'].strftime('%Y-%m-%d %H:%M:%S')
                
                writer.writerow([
                    formatted_datetime,
                    f"{ohlcv['open']:.4f}",
                    f"{ohlcv['high']:.4f}",
                    f"{ohlcv['low']:.4f}",
                    f"{ohlcv['close']:.4f}",
                    ohlcv['volume']
                ])
        
        # 刪除臨時的trades文件
        # os.remove(trades_csv_path)
        
        logging.info(f"成功下載並轉換 {symbol} 的OHLCV數據，下載時間: {download_time:.2f}秒")
        return symbol, ohlcv_csv_path, True, download_time
        
    except Exception as e:
        logging.error(f"下載 {symbol} 失敗: {str(e)}")
        import traceback
        logging.error(f"錯誤詳情: {traceback.format_exc()}")
        return symbol, "", False, 0.0
    except:
        # 捕獲所有其他異常，包括系統級異常
        logging.error(f"下載 {symbol} 發生未知錯誤")
        import traceback
        logging.error(f"未知錯誤詳情: {traceback.format_exc()}")
        return symbol, "", False, 0.0

class MultiProcessTradesDownloader:
    """多進程trades下載器"""
    
    def __init__(self, feed: DataFeed = DataFeed.SIP, max_workers: int = None, condition_filter: str = None, interval_seconds: int = 15):
        self.feed = feed
        self.max_workers = max_workers or min(mp.cpu_count(), 10)  # 限制最大進程數
        self.interval_seconds = interval_seconds  # K線間隔秒數
        
        # 處理condition過濾
        self.condition_filter = condition_filter or os.getenv('CONDITION_FILTER', None)
        self._cond_blacklist_codes: set[str] = self._normalize_condition_filter(self.condition_filter)
    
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

    @staticmethod
    def generate_replay_cutoff_times(selected_date: str, time_frame: str, interval_minutes: int, end_time: str | None, base_open_time: time = time(9, 30)):
        """
        依規格產生回放用的截止時間序列（字串 HH:MM:SS）。
        規則：
        - 基準起點為當天 09:30，加上 (interval_minutes - 1) 分鐘，之後每隔 interval_minutes 分鐘取一個截止時間。
          例如 interval=5 => 09:34, 09:39, 09:44, ...
        - 若 time_frame 為秒級（包含 's'），則秒數固定：
          - 若 end_time 有秒，例如 HH:MM:SS，則固定該秒；
          - 否則固定為 00 秒。
        - 若 end_time 為 None，呼叫端需傳入預設掃描截止時間（例如 queryInfo.scan_end_time）。
        - 回傳時間不可超過 end_time（包含式）。
        """
        try:
            if interval_minutes is None or interval_minutes <= 0:
                return []

            # 規範 end_time 為 HH:MM:SS
            end_time_str = (end_time or "").strip()
            if not end_time_str:
                return []

            # 允許 HH:MM 或 HH:MM:SS
            try:
                if len(end_time_str.split(":")) == 2:
                    end_time_str = f"{end_time_str}:00"
                end_dt = pd.to_datetime(f"{selected_date} {end_time_str}")
            except Exception:
                return []

            # 秒級與否
            is_second_tf = isinstance(time_frame, str) and ('s' in time_frame.lower())

            # 秒錨點：若 end_time 指定了秒，沿用；否則 0 秒
            sec_anchor = 0
            try:
                sec_anchor = int(end_time_str.split(":")[2]) if len(end_time_str.split(":")) == 3 else 0
            except Exception:
                sec_anchor = 0

            # 基準起點 09:30:00 + (interval-1) 分鐘
            base_dt = pd.to_datetime(f"{selected_date} {base_open_time.hour:02d}:{base_open_time.minute:02d}:00")
            start_dt = base_dt + timedelta(minutes=max(0, interval_minutes - 1))

            # 若為秒級，套用固定秒
            if is_second_tf:
                start_dt = start_dt.replace(second=sec_anchor)
                end_dt = end_dt.replace(second=sec_anchor)

            # 生成序列（包含 end_dt）
            results = []
            current = start_dt
            while current <= end_dt:
                results.append(current.strftime('%H:%M:%S'))
                current = current + timedelta(minutes=interval_minutes)

            return results
        except Exception:
            logging.exception("generate_replay_cutoff_times failed")
            return []
        
    def download_multiple_stocks(
        self,
        symbols: List[str],
        start: datetime,
        end: datetime,
        output_dir: str = "ohlcv_data",
        progress_callback=None
    ) -> Dict[str, str]:
        """
        多進程下載多隻股票的OHLCV數據
        
        Args:
            symbols: 股票代碼列表
            start: 開始時間
            end: 結束時間
            output_dir: 輸出目錄
            progress_callback: 進度回調函數
            
        Returns:
            Dict[symbol, output_path] 成功下載的股票
        """
        # 準備參數
        args_list = [(symbol, start, end, output_dir, self.feed, self._cond_blacklist_codes, self.interval_seconds) for symbol in symbols]
        
        successful_downloads = {}
        download_times = {}  # 存儲每個股票的下載時間
        total_symbols = len(symbols)
        
        logging.info(f"開始下載 {total_symbols} 隻股票的OHLCV數據，使用 {self.max_workers} 個進程")
        
        with ProcessPoolExecutor(max_workers=self.max_workers) as executor:
            # 提交所有任務
            future_to_symbol = {
                executor.submit(download_single_stock_trades, args): args[0] 
                for args in args_list
            }
            
            # 處理完成的任務
            completed = 0
            total_download_time = 0.0
            for future in as_completed(future_to_symbol):
                try:
                    result = future.result()
                    # 確保返回值格式正確
                    if len(result) == 4:
                        symbol, output_path, success, download_time = result
                    else:
                        # 如果返回值格式不正確，使用預設值
                        symbol = result[0] if len(result) > 0 else "UNKNOWN"
                        output_path = result[1] if len(result) > 1 else ""
                        success = result[2] if len(result) > 2 else False
                        download_time = result[3] if len(result) > 3 else 0.0
                        logging.warning(f"返回值格式不正確: {result}")
                    
                    completed += 1
                    
                    if success:
                        successful_downloads[symbol] = output_path
                        download_times[symbol] = download_time
                        total_download_time += download_time
                        logging.info(f"完成 {symbol} ({completed}/{total_symbols}) - 下載時間: {download_time:.2f}秒")
                    else:
                        logging.error(f"失敗 {symbol} ({completed}/{total_symbols})")
                    
                    # 調用進度回調
                    if progress_callback:
                        progress_callback(completed, total_symbols, symbol, success)
                        
                except Exception as e:
                    completed += 1
                    symbol = future_to_symbol.get(future, "UNKNOWN")
                    logging.error(f"處理 {symbol} 結果時發生錯誤: {str(e)}")
                    logging.error(f"錯誤詳情: {type(e).__name__}: {e}")
                    
                    # 調用進度回調
                    if progress_callback:
                        progress_callback(completed, total_symbols, symbol, False)
        
        # 計算統計信息
        avg_download_time = total_download_time / len(successful_downloads) if successful_downloads else 0
        logging.info(f"下載完成！成功: {len(successful_downloads)}/{total_symbols}")
        logging.info(f"總下載時間: {total_download_time:.2f}秒")
        logging.info(f"平均下載時間: {avg_download_time:.2f}秒/股票")
        
        # 顯示詳細的時間統計
        if download_times:
            print(f"\n=== 下載時間統計 ===")
            print(f"總下載時間: {total_download_time:.2f}秒")
            print(f"平均下載時間: {avg_download_time:.2f}秒/股票")
            print(f"最快下載: {min(download_times.values()):.2f}秒")
            print(f"最慢下載: {max(download_times.values()):.2f}秒")
            print(f"\n各股票下載時間:")
            for symbol, time_taken in sorted(download_times.items(), key=lambda x: x[1], reverse=True):
                print(f"  {symbol}: {time_taken:.2f}秒")
        
        return successful_downloads

    def merge_data_for_replay(self, successful_downloads: Dict[str, str], cutoff_time_str: str, output_dir: str, date_str: str) -> str:
        """
        Merge downloaded data into a single CSV for replay up to a specific cutoff time.
        """
        try:
            # Target columns structure
            # datetime, TQQQ_open, TQQQ_high, TQQQ_low, TQQQ_close, TQQQ_volume, 
            # AAPL_close, AAPL_volume, ...
            
            target_symbols = ['TQQQ', 'AAPL', 'NVDA', 'MSFT', 'AMZN', 'GOOG', 'META', 'TSLA']
            
            # Load all dataframes
            dfs = {}
            for symbol in target_symbols:
                if symbol in successful_downloads:
                    df = pd.read_csv(successful_downloads[symbol])
                    df['datetime'] = pd.to_datetime(df['datetime'])
                    dfs[symbol] = df
                else:
                    logging.warning(f"Missing data for {symbol}")
                    # Create empty DF with required columns if missing? 
                    # For now just skip, but this might break the merge if TQQQ is missing
            
            if 'TQQQ' not in dfs:
                logging.error("TQQQ data is missing, cannot generate replay CSV")
                return ""

            # Base dataframe from TQQQ
            cutoff_dt = pd.to_datetime(f"{date_str} {cutoff_time_str}")
            
            # Filter TQQQ data up to cutoff
            base_df = dfs['TQQQ'][dfs['TQQQ']['datetime'] <= cutoff_dt].copy()
            base_df = base_df[['datetime', 'open', 'high', 'low', 'close', 'volume']]
            base_df.columns = ['datetime', 'TQQQ_open', 'TQQQ_high', 'TQQQ_low', 'TQQQ_close', 'TQQQ_volume']
            
            # Merge other symbols
            for symbol in target_symbols:
                if symbol == 'TQQQ':
                    continue
                
                if symbol in dfs:
                    symbol_df = dfs[symbol][dfs[symbol]['datetime'] <= cutoff_dt].copy()
                    symbol_df = symbol_df[['datetime', 'close', 'volume']]
                    symbol_df.columns = ['datetime', f'{symbol}_close', f'{symbol}_volume']
                    
                    # Merge on datetime
                    base_df = pd.merge(base_df, symbol_df, on='datetime', how='left')
                else:
                    # Add empty columns if missing
                    base_df[f'{symbol}_close'] = pd.NA
                    base_df[f'{symbol}_volume'] = pd.NA
            
            # Fill NaN values (forward fill then 0)
            base_df = base_df.ffill().fillna(0)
            
            # Format datetime
            base_df['datetime'] = base_df['datetime'].dt.strftime('%Y-%m-%d %H:%M:%S')
            
            # Save to CSV
            # Filename format: replay_YYYY-MM-DD_HH-MM-SS.csv
            filename = f"replay_{date_str}_{cutoff_time_str.replace(':', '-')}.csv"
            output_path = os.path.join(output_dir, filename)
            base_df.to_csv(output_path, index=False)
            
            return output_path
            
        except Exception as e:
            logging.error(f"Failed to merge data for replay at {cutoff_time_str}: {e}")
            import traceback
            logging.error(traceback.format_exc())
            return ""

def main():
    """主函數示例 - 支持命令行參數指定時間框架"""
    import argparse
    
    # 解析命令行參數
    parser = argparse.ArgumentParser(description='多進程股票trades下載器')
    parser.add_argument('--timeframe', '-t', type=str, default='1m', 
                       choices=['1s','15s', '1m', '5m', '15m', '30m', '1h'],
                       help='K線時間框架: 1s(1秒), 15s(15秒), 1m(1分鐘), 5m(5分鐘), 15m(15分鐘), 30m(30分鐘), 1h(1小時)')
    parser.add_argument('--symbols', '-s', type=str, nargs='+', 
                       help='指定要下載的股票代碼，不指定則使用預設列表')
    parser.add_argument('--workers', '-w', type=int, default=8,
                       help='並行進程數，預設8')
    parser.add_argument('--feed', '-f', type=str, default='SIP', 
                       choices=['IEX', 'SIP'],
                       help='數據源: IEX(免費) 或 SIP(付費)，預設SIP')
    parser.add_argument('--output', '-o', type=str, default='ohlcv_data',
                       help='輸出目錄，預設ohlcv_data')
    parser.add_argument('--date', type=str, help='日期 (YYYY-MM-DD)，若指定則進入回放生成模式')
    parser.add_argument('--end-time', type=str, default='12:00', help='結束時間 (HH:MM)，預設12:00')
    
    args = parser.parse_args()
    
    # 時間框架映射
    timeframe_map = {
        '1s': 1,
        '15s': 15,
        '1m': 60,
        '5m': 300,
        '15m': 900,
        '30m': 1800,
        '1h': 3600
    }
    
    interval_seconds = timeframe_map[args.timeframe]
    
    load_dotenv()
    
    print(f"=== 多進程股票trades下載器 ===")
    print(f"時間框架: {args.timeframe} ({interval_seconds}秒)")
    print(f"數據源: {args.feed}")
    print(f"並行進程數: {args.workers}")
    print(f"輸出目錄: {args.output}")
    
    replay_mode = False
    date_str = ""
    
    if args.date:
        replay_mode = True
        date_str = args.date
        print(f"模式: 回放生成 (日期: {date_str}, 結束時間: {args.end_time})")
        
        # Parse date and times
        try:
            target_date = datetime.strptime(date_str, '%Y-%m-%d').date()
            
            # Start: 09:30 ET
            start_et = datetime.combine(target_date, time(9, 30), tzinfo=ZoneInfo("America/New_York"))
            
            # End: args.end_time ET
            h, m = map(int, args.end_time.split(':'))
            end_et = datetime.combine(target_date, time(h, m), tzinfo=ZoneInfo("America/New_York"))
            
            # Target symbols for replay
            sample_symbols = ['TQQQ', 'AAPL', 'NVDA', 'MSFT', 'AMZN', 'GOOG', 'META', 'TSLA']
            print(f"回放模式目標股票: {', '.join(sample_symbols)}")
            
        except ValueError as e:
            print(f"日期或時間格式錯誤: {e}")
            return
    else:
        # 股票列表
        if args.symbols:
            sample_symbols = args.symbols
            print(f"自定義股票: {', '.join(sample_symbols)}")
        else:
            # 預設股票列表
            sample_symbols = ["AAPL"]
            print(f"預設股票列表: {len(sample_symbols)} 隻股票")
        
        # 設置時間範圍（美東時間）- 舊邏輯保持不變，或可視需要修改
        start_et = datetime(2025, 11, 14, 4, 0, tzinfo=ZoneInfo("America/New_York"))
        end_et = datetime(2025, 11, 14, 4, 30, tzinfo=ZoneInfo("America/New_York"))
        print(f"時間範圍: {start_et.strftime('%Y-%m-%d %H:%M:%S %Z')} 到 {end_et.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    
    # 選擇數據源
    feed = DataFeed.SIP
    
    # 創建下載器
    downloader = MultiProcessTradesDownloader(
        feed=feed, 
        max_workers=args.workers,
        condition_filter=None,  # 可以設置condition過濾
        interval_seconds=interval_seconds
    )
    
    # 定義進度回調
    def progress_callback(completed, total, symbol, success):
        status = "✓" if success else "✗"
        percentage = (completed / total) * 100
        print(f"[{completed:3d}/{total:3d}] ({percentage:5.1f}%) {status} {symbol}")
    
    print(f"\n開始下載...")
    print("=" * 60)
    
    # 記錄總開始時間
    import time as time_module
    total_start_time = time_module.time()
    
    # 開始下載
    results = downloader.download_multiple_stocks(
        symbols=sample_symbols,
        start=start_et,
        end=end_et,
        output_dir=args.output,
        progress_callback=progress_callback
    )
    
    # 計算總時間
    total_end_time = time_module.time()
    total_time = total_end_time - total_start_time
    
    print("=" * 60)
    print(f"\n下載完成！")
    print(f"成功: {len(results)}/{len(sample_symbols)} 隻股票")
    print(f"失敗: {len(sample_symbols) - len(results)} 隻股票")
    print(f"總執行時間: {total_time:.2f}秒")
    
    if results:
        print(f"\n成功下載的文件:")
        for symbol, path in sorted(results.items()):
            if os.path.exists(path):
                file_size = os.path.getsize(path)
                print(f"  {symbol}: {path} ({file_size:,} bytes)")
                
    # Replay generation logic
    if replay_mode and results:
        print(f"\n=== 生成回放 CSV ===")
        cutoff_times = MultiProcessTradesDownloader.generate_replay_cutoff_times(
            selected_date=date_str,
            time_frame=args.timeframe,
            interval_minutes=5, # Spec says 5 minutes for CSV generation
            end_time=args.end_time
        )
        
        print(f"預計生成 {len(cutoff_times)} 個時間點的 CSV...")
        generated_count = 0
        for cutoff in cutoff_times:
            output_path = downloader.merge_data_for_replay(results, cutoff, args.output, date_str)
            if output_path:
                generated_count += 1
                # print(f"  Generated: {output_path}") # Optional: print each file
        
        print(f"成功生成 {generated_count} 個回放 CSV 文件")
    
    # 檢查失敗的股票
    failed_symbols = set(sample_symbols) - set(results.keys())
    if failed_symbols:
        print(f"\n失敗的股票: {', '.join(sorted(failed_symbols))}")
    
    print(f"\n所有文件保存在: {os.path.abspath(args.output)}")

if __name__ == "__main__":
    main()
