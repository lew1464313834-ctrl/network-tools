import requests
import re
import os
import time
import random
import threading
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import queue

#代理配置（用于绕过反爬机制暂时注释）
# PROXY_CONFIGS = [
#     {
#         "tunnel": 
#         "username": 
#         "password": 
#     }
# ]

START_PAGE = 1
END_PAGE = 5809
PAGE_SIZE = 20
TIME_START = "2019-01-01"
SAVE_DIR = r"./downloaded_pdfs"
RETRY_TIMES = 1
DELAY = 0.0
PAGE_THREAD_NUM = 20
DOWNLOAD_THREAD_NUM = 30
TIMEOUT = 10
MAX_FAILED_PAGES = 5  # 最大连续失败页面数，超过此数值则停止程序

stats = {
    "downloaded": 0,
    "failed": 0,
    "skipped": 0,
    "page_failed": 0
}
stats_lock = threading.Lock()
consecutive_failures = 0  # 连续失败页面计数器
consecutive_failures_lock = threading.Lock()

# proxy_queue = queue.Queue()
# for idx in range(len(PROXY_CONFIGS)):
#     proxy_queue.put(idx)

# 获取代理（用于绕过反爬机制暂时注释）
# def get_proxy():
#     try:
#         idx = proxy_queue.get(timeout=2)
#         config = PROXY_CONFIGS[idx]
#         proxies = {
#             "http": f"http://{config['username']}:{config['password']}@{config['tunnel']}/",
#             "https": f"http://{config['username']}:{config['password']}@{config['tunnel']}/"
#         }
#         proxy_queue.put(idx)
#         return proxies
#     except:
#         return None


def download_pdf(item):
    os.makedirs(SAVE_DIR, exist_ok=True)

    sec_code = item['证券代码']
    title = re.sub(r'[\\/:*?"<>|]', '_', item['标题'])[:50]
    file_name = f"{sec_code}_{title}.pdf"
    save_path = os.path.join(SAVE_DIR, file_name)

    if os.path.exists(save_path):
        with stats_lock:
            stats["skipped"] += 1
        return f"跳过：{file_name}"

    for _ in range(RETRY_TIMES):
        try:
            # proxies = get_proxy()
            headers = {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/144.0.0.0 Safari/537.36',
                'Connection': 'close'
            }

            response = requests.get(
                item['下载链接'],
                # proxies=proxies,
                headers=headers,
                timeout=TIMEOUT,
                stream=True
            )

            if response.status_code == 200:
                with open(save_path, 'wb') as f:
                    f.write(response.content)
                with stats_lock:
                    stats["downloaded"] += 1
                return f"成功：{file_name}"
            elif response.status_code in [403, 401, 503]:
                continue
            break
        except:
            continue

    with stats_lock:
        stats["failed"] += 1
    return f"失败：{sec_code}_{title}"


def is_valid_time(title):
    year_match = re.search(r'20(19|20|21|22|23|24|25)', title)
    return year_match is not None

# 爬取单页数据并下载符合条件的PDF文件
def crawl_page(page):
    try:
        headers = {
            'Accept': 'application/json, */*; q=0.01',
            'Content-Type': 'application/x-www-form-urlencoded',
            'Origin': 'https://www.szse.cn',#需要爬取的目标站点
            'Referer': 'https://www.szse.cn/application/search/index.html',
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/144.0.0.0 Safari/537.36',
            'X-Request-Type': 'ajax',
            'X-Requested-With': 'XMLHttpRequest',
            'Connection': 'close'
        }

        params = {'random': random.random()}
        data = {
            'keyword': '股东大会决议公告',
            'range': 'title',
            'time': '1',
            'orderby': 'score',
            'currentPage': str(page),
            'pageSize': str(PAGE_SIZE),
            'openChange': 'true',
            'searchtype': '1',
        }

        # proxies = get_proxy()

        #保存发送post请求的响应结果，返回的json数据中包含了符合条件的公告信息
        response = requests.post(
            'https://www.szse.cn/api/search/content',
            params=params,
            headers=headers,
            data=data,
            # proxies=proxies,
            timeout=TIMEOUT
        ).json()

        valid_items = []
        for item in response.get('data', []):
            title = item.get('doctitle', '')
            if is_valid_time(title):
                code_match = re.search(r'\d{6}', item.get('doccontent', ''))
                sec_code = code_match.group() if code_match else f"未知_{int(time.time())}"
                clean_title = re.sub(r'<[^>]+>', '', title)
                valid_items.append({
                    '证券代码': sec_code,
                    '标题': clean_title,
                    '下载链接': item.get('docpuburl', '')
                })

        if valid_items:
            with ThreadPoolExecutor(max_workers=DOWNLOAD_THREAD_NUM) as download_executor:
                futures = [download_executor.submit(download_pdf, item) for item in valid_items]
                for future in as_completed(futures):
                    result = future.result()
                    print(f"[{page}页] {result}")
                    
                    # 检查是否是失败结果
                    if "失败" in result:
                        global consecutive_failures
                        with consecutive_failures_lock:
                            consecutive_failures += 1
                            if consecutive_failures >= MAX_FAILED_PAGES:
                                print(f"连续失败页面达到{consecutive_failures}个，程序即将退出...")
                                os._exit(1)  # 强制退出程序
                    else:
                        # 如果成功，重置连续失败计数
                        with consecutive_failures_lock:
                            consecutive_failures = 0

        return f"[{page}页] 采集完成"

    except Exception as e:
        with stats_lock:
            stats["page_failed"] += 1
        # 更新连续失败计数
        global consecutive_failures
        with consecutive_failures_lock:
            consecutive_failures += 1
            if consecutive_failures >= MAX_FAILED_PAGES:
                print(f"连续失败页面达到{consecutive_failures}个，程序即将退出...")
                os._exit(1)  # 强制退出程序
        return f"[{page}页] 采集失败：{str(e)[:50]}..."


def main():
    start_time = datetime.now()
    print(f"===== 启动：{start_time.strftime('%Y-%m-%d %H:%M:%S')} =====")
    print(f"最大允许连续失败页面数：{MAX_FAILED_PAGES}")
    # print(f"配置：页面线程{PAGE_THREAD_NUM} | 下载线程{DOWNLOAD_THREAD_NUM} | 代理数{len(PROXY_CONFIGS)}")
    print(f"保存路径：{os.path.abspath(SAVE_DIR)}")

    target_end = datetime.now().replace(hour=15, minute=0, second=0, microsecond=0)
    remaining = (target_end - start_time).total_seconds()
    print(f"剩余时间：{remaining / 60:.1f}分钟 | 需速度：{END_PAGE / (remaining / 60):.1f}页/分钟")

    page_list = list(range(START_PAGE, END_PAGE + 1))
    with ThreadPoolExecutor(max_workers=PAGE_THREAD_NUM) as page_executor:
        futures = {page_executor.submit(crawl_page, page): page for page in page_list}

        completed = 0
        for future in as_completed(futures):
            completed += 1
            result = future.result()
            print(result)
            
            # 如果结果包含失败提示，也重置连续失败计数
            if "采集完成" in result:
                global consecutive_failures
                with consecutive_failures_lock:
                    consecutive_failures = 0

            if completed % 100 == 0:
                elapsed = (datetime.now() - start_time).total_seconds()
                speed = completed / elapsed * 60
                remaining_pages = END_PAGE - completed
                eta = remaining_pages / speed if speed > 0 else 999
                with stats_lock:
                    print(
                        f"\n===== 进度：{completed}/{END_PAGE}页 | 速度：{speed:.1f}页/分钟 | 预计剩余：{eta:.1f}分钟 =====")
                    print(
                        f"统计：成功{stats['downloaded']} | 失败{stats['failed']} | 跳过{stats['skipped']} | 页面失败{stats['page_failed']}")

    end_time = datetime.now()
    elapsed = (end_time - start_time).total_seconds()
    print(f"\n===== 采集完成 =====")
    print(f"总耗时：{elapsed / 60:.1f}分钟 | 平均速度：{END_PAGE / (elapsed / 60):.1f}页/分钟")
    print(f"PDF统计：成功{stats['downloaded']} | 失败{stats['failed']} | 跳过{stats['skipped']}")
    print(f"页面统计：成功{END_PAGE - stats['page_failed']} | 失败{stats['page_failed']}")
    print(f"保存位置：{os.path.abspath(SAVE_DIR)}")


if __name__ == "__main__":
    import sys

    sys.stdout.reconfigure(encoding='utf-8')
    main()