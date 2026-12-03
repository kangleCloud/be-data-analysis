# 直接脚本入口不能让app/calendar遮蔽标准库calendar；模块入口沿用原搜索路径。
if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path
    sys.path[0] = str(Path(__file__).resolve().parent.parent)


import akshare as ak

stock_zh_a_hist_em_df = ak.stock_zh_a_hist_em(symbol="601398", period="daily", start_date="20261201", end_date='20261201', adjust="")
print(stock_zh_a_hist_em_df)