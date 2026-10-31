"""自定义常用 URL 方法"""

import asyncio
import os
import random
import shutil
import socket
import tempfile
import time
import aiohttp
import anyio
import requests
from pathlib import Path
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from colorama import Fore, Style
from tqdm.asyncio import tqdm

from ..constants.tooldelta_cli import ALL_AVAILABLE_GITHUB_MIRRORS, TDDEPENDENCY_REPO_RAW
from ..version import get_tool_delta_version
from . import fmts

def github_mirror_urls(url: str) -> tuple[str, ...]:
    """Return mirror URLs for a GitHub URL, or the URL itself for other hosts."""
    for mirror in ALL_AVAILABLE_GITHUB_MIRRORS:
        legacy_prefix = mirror + "https://"
        if url.startswith(legacy_prefix):
            url = "https://" + url[len(legacy_prefix) :]
            break
    if url.startswith((
        "https://raw.githubusercontent.com/",
        "https://github.com/",
        "https://api.github.com/",
    )):
        return tuple(mirror + url for mirror in ALL_AVAILABLE_GITHUB_MIRRORS)
    return (url,)


def github_get(url: str, **kwargs) -> requests.Response:
    """Fetch a URL, racing supported GitHub mirrors and returning the first valid response."""
    urls = github_mirror_urls(url)
    if len(urls) == 1:
        response = requests.get(url, **kwargs)
        response.raise_for_status()
        return response

    errors: list[str] = []
    for _ in range(3):
        candidates = random.sample(urls, min(3, len(urls)))
        executor = ThreadPoolExecutor(max_workers=len(candidates))
        futures = {
            executor.submit(requests.get, candidate, **kwargs): candidate
            for candidate in candidates
        }
        try:
            pending = set(futures)
            while pending:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    try:
                        response = future.result()
                        response.raise_for_status()
                        for other in pending:
                            other.cancel()
                        return response
                    except Exception as err:
                        errors.append(f"{futures[future]}: {err}")
        finally:
            executor.shutdown(wait=False, cancel_futures=True)
    raise requests.RequestException("所有 GitHub 镜像请求均失败: " + "; ".join(errors))


async def download_file_urls(download_url2dst: list[tuple[str, Path]]) -> None:
    """
    从给定的URL并发下载文件到指定的目标路径。

    Args:
        download_url2dst (List[Tuple[str, Path]]): 包含多个元组的列表，每个元组包含：
            - url (str): 要下载的文件的URL。
            - dst (Path): 下载的文件将保存的目标路径。

    Returns:
        None
    """
    async def download_file(
        session: aiohttp.ClientSession,
        url: str,
        i: int,
        file_path: Path,
    ) -> None:
        """
        从给定的URL下载单个文件到指定的目标路径。

        Args:
            session (aiohttp.ClientSession): 用于发送HTTP请求的aiohttp客户端会话。
            url (str): 要下载的文件的URL。
            i (int): 下载任务的索引，用于进度条定位。
            sem (asyncio.Semaphore): 用于限制同时进行的下载任务数量的信号量。
            sem2 (asyncio.Semaphore): 用于限制显示的进度条数量的信号量。
            file_path (str): 下载的文件将保存的目标路径。

        Returns:
            tqdm: 下载任务的进度条。
        """
        async with sem2:
            progress_bar = tqdm(
                desc=f"• Downloading {Fore.CYAN}{url.split('/')[-1]}{Style.RESET_ALL}: {Fore.YELLOW}Pending...{Style.RESET_ALL}",
                total=0,
                unit="MB",
                unit_scale=True,
                bar_format="{desc}",
                position=i,
            )
            try:
                async with sem:
                    errors: list[Exception] = []
                    for attempt in range(3):
                        progress_bar.reset(total=0)
                        progress_bar.set_description_str(
                            f"• Downloading {Fore.CYAN}{url.split('/')[-1]}{Style.RESET_ALL}: {Fore.YELLOW}Attempt {attempt + 1}/3...{Style.RESET_ALL}"
                        )
                        mirror_urls = github_mirror_urls(url)
                        candidates = random.sample(mirror_urls, min(3, len(mirror_urls)))
                        bytes_received = dict.fromkeys(candidates, 0)
                        task_urls = {
                            asyncio.create_task(
                                download_candidate(
                                    session, candidate, file_path, bytes_received
                                )
                            ): candidate
                            for candidate in candidates
                        }
                        pending = set(task_urls)
                        started_at = time.monotonic()
                        try:
                            while pending:
                                done, pending = await asyncio.wait(
                                    pending,
                                    timeout=max(0, 3 - (time.monotonic() - started_at)),
                                    return_when=asyncio.FIRST_COMPLETED,
                                )
                                for task in done:
                                    try:
                                        temp_path = task.result()
                                        os.replace(temp_path, file_path)
                                        progress_bar.set_description_str(
                                            f"• Downloading {Fore.CYAN}{url.split('/')[-1]}{Style.RESET_ALL}: {Fore.GREEN}Succeed{Style.RESET_ALL}"
                                        )
                                        progress_bar.bar_format = "{desc}"
                                        progress_bar.refresh()
                                        return
                                    except Exception as err:
                                        errors.append(err)
                                if time.monotonic() - started_at >= 3 and pending:
                                    winner = max(
                                        pending, key=lambda task: bytes_received[task_urls[task]]
                                    )
                                    for task in pending:
                                        if task is not winner:
                                            task.cancel()
                                    result = await asyncio.gather(winner, return_exceptions=True)
                                    if isinstance(result[0], Path):
                                        os.replace(result[0], file_path)
                                        progress_bar.set_description_str(
                                            f"• Downloading {Fore.CYAN}{url.split('/')[-1]}{Style.RESET_ALL}: {Fore.GREEN}Succeed{Style.RESET_ALL}"
                                        )
                                        progress_bar.bar_format = "{desc}"
                                        progress_bar.refresh()
                                        return
                                    errors.append(result[0])
                                    break
                        finally:
                            for task in task_urls:
                                task.cancel()
                            results = await asyncio.gather(*task_urls, return_exceptions=True)
                            for result in results:
                                if isinstance(result, Path):
                                    result.unlink(missing_ok=True)
                        if attempt < 2:
                            await asyncio.sleep(attempt + 1)
                    raise RuntimeError(
                        f"文件下载失败，已重试 3 轮: {url}: {errors[-1] if errors else 'no response'}"
                    )
            except BaseException:
                progress_bar.set_description_str(
                    f"• Downloading {Fore.CYAN}{url.split('/')[-1]}{Style.RESET_ALL}: {Fore.RED}Failed{Style.RESET_ALL}"
                )
                progress_bar.bar_format = "{desc}"
                progress_bar.refresh()
                raise
            finally:
                progress_bar.close()

    async def download_candidate(
        session: aiohttp.ClientSession,
        url: str,
        file_path: Path,
        bytes_received: dict[str, int],
    ) -> Path:
        fd, temp_name = tempfile.mkstemp(
            dir=file_path.parent, prefix=f".{file_path.name}.", suffix=".tmp"
        )
        temp_path = Path(temp_name)
        try:
            os.close(fd)
            async with session.get(url) as response:
                response.raise_for_status()
                async with await anyio.open_file(temp_path, "wb") as f:
                    async for chunk in response.content.iter_chunked(64 * 1024):
                        await f.write(chunk)
                        bytes_received[url] += len(chunk)
            return temp_path
        except BaseException:
            temp_path.unlink(missing_ok=True)
            raise

    sem = asyncio.Semaphore(6)  # 限制同时进行的文件任务数量
    sem2 = asyncio.Semaphore(10)  # 只显示 10 个下载任务

    timeout = aiohttp.ClientTimeout(total=None, sock_connect=10, sock_read=30)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        tasks: list[asyncio.Task] = []

        for i, (url, dst) in enumerate(download_url2dst):
            dst.parent.mkdir(parents=True, exist_ok=True)
            task: asyncio.Task = asyncio.create_task(
                download_file(session, url, i, dst)
            )
            tasks.append(task)

        try:
            await asyncio.gather(*tasks)
        except BaseException:
            # 等待其余任务清理临时文件后，再关闭会话并传播异常。
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise


def githubdownloadurl_to_rawurl(url: str) -> str:
    """将 GitHub 下载链接转换为原始链接

    Args:
        url (str): 原始链接

    Returns:
        str: 原始链接
    """
    try:
        if url.startswith("https://github.com/"):
            return requests.head(url, allow_redirects=True).url
        return url
    except Exception:
        return url


def progress_bar(
    current: float,
    total: float,
    length: float = 20,
    color1: str = "§f",
    color2: str = "§b",
) -> str:
    """执行进度条

    Args:
        current (float | int): 当前进度值
        total (float | int): 总进度值
        length (int): 进度条长度.
        color1 (str): 进度条颜色 1.
        color2 (str): 进度条颜色 2.

    Returns:
        str: 格式化后的进度条字符串
    """
    pc = round(min(1, current / total) * length)
    return fmts.colormode_replace(
        color1 + " " * pc + color2 + " " * (20 - pc) + "§r ", 7
    )


def download_progress_bar(
    current_bytes: int, total_bytes: int, speed: float = 0
) -> None:
    """构建下载进度条

    Args:
        current_bytes (int): 当前已下载的字节数
        total_bytes (int): 文件总字节数
        speed ( float): 下载速度.
    """
    progressBar = progress_bar(current_bytes, total_bytes)
    b = f"{progressBar} {pretty_kb(current_bytes)}B / {pretty_kb(total_bytes)}B"
    if speed != 0:
        b += f" ({pretty_kb(speed)}B/s)    "
    print(b, end="\r", flush=True)


KB = 1024
MB = 1024 * KB


def pretty_kb(n: float) -> str:
    """将字节数转换为可读性更好的字符串表示形式

    Args:
        n (float): 字节数

    Returns:
        str: 可读性更好的字符串表示形式
    """
    if n >= MB:
        return f"{round(n / MB, 2)}M"
    if n >= KB:
        return f"{round(n / KB, 2)}K"
    return f"{round(n, 1)}"


def is_common_text_file(url_path: str) -> bool:
    """判断是否为常见的文本文件.

    Args:
        url_path (str): 文件路径

    Returns:
        bool: 是否为常见的文本文件
    """
    return any(
        url_path.endswith(i)
        for i in [
            ".txt",
            ".yml",
            ".md",
            ".xml",
            ".html",
            ".py",
            ".h",
            ".c",
            ".pyi",
            ".js",
            ".json",
        ]
    )


def get_file_size(url: str) -> int | None:
    """
    获取文件大小 (不安全的, 有可能无法获取到正确大小)

    Args:
        url (str): 网址

    Returns:
        Union[int, None]: 文件大小（单位：字节）
    """
    response = requests.head(url, timeout=10)
    if "content-length" in response.headers:
        file_size = int(response.headers["content-length"])
        return file_size
    return None


def download_file_chunk(url: str, start_byte: int, end_byte: int, save_dir: str) -> int:
    """下载文件的代码块

    Args:
        url (str): 文件的 URL 地址
        start_byte (int): 下载的起始字节位置
        end_byte (int): 下载的结束字节位置
        save_dir (str): 文件保存的目录

    Returns:
        int: 已下载的字节数
    """
    headers = {"Range": f"bytes={start_byte}-{end_byte}"}
    response = requests.get(url, headers=headers, stream=True, timeout=10)
    response.raise_for_status()
    with open(save_dir + ".tmp", "rb+") as dwnf:
        dwnf.seek(start_byte)
        downloaded_bytes = 0
        for chunk in response.iter_content(chunk_size=8192):
            dwnf.write(chunk)
            downloaded_bytes += len(chunk)
        return downloaded_bytes


def download_file_singlethreaded(url: str, save_dir: str) -> None:
    """下载单个文件

    Args:
        url (str): 文件的 URL 地址
        save_dir (str): 文件保存的目录
        ignore_warnings (bool, optional): 是否忽略警告
    """
    with requests.get(url, stream=True, timeout=10) as res:
        res.raise_for_status()
        filesize = get_file_size(url)
        chunk_size = 8192
        useSpeed: float = 0
        # nowsize: 当前已下载的字节数
        nowsize: int = 0
        lastime: float = 1
        with open(save_dir + ".tmp", "wb") as dwnf:
            for chk in res.iter_content(chunk_size):
                nowtime = time.time()
                if nowtime != lastime:
                    useSpeed = chunk_size / (nowtime - lastime)
                    lastime = nowtime
                nowsize += len(chk)
                dwnf.write(chk)
                if nowsize % 81920 == 0 and filesize:  # 每下载 10 个数据块更新一次进度
                    download_progress_bar(nowsize, filesize, useSpeed)
        shutil.move(save_dir + ".tmp", save_dir)


def download_unknown_file(url: str, save_dir: str) -> None:
    """下载未知文件

    Args:
        url (str): 文件的 URL 地址
        save_dir (str): 文件保存的目录
    """
    # 鉴于 Content-Length 不一定表示文件原始大小，二进制文件与文本文件需要分开下载
    # 否则显示的下载条会异常
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    if is_common_text_file(save_dir):
        # 文本文件，体积可能不大
        with open(save_dir, "wb") as f:
            f.write(resp.content)
    download_file_singlethreaded(url, save_dir)


def get_free_port(start: int = 2000, end: int = 65535) -> int:
    """获取空闲端口号

    Args:
        start (int, optional): 起始端口号.
        end (int, optional): 结束端口号.

    Raises:
        Exception: 未找到空闲端口

    Returns:
        int: 空闲端口号
    """
    for port in range(start, end):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("localhost", port))
                return port
            except OSError:
                fmts.print_war(f"端口 {port} 正被占用，跳过")
    raise ValueError(f"未找到空闲端口 ({start}~{end})")


def check_update() -> None:
    """检查更新"""
    try:
        resp = github_get(
            "https://api.github.com/repos/ToolDelta-Basic/ToolDelta/releases/latest",
            timeout=5,
        )
        resp.raise_for_status()
        latest_version = resp.json()["tag_name"]
        current_version = ".".join(map(str, get_tool_delta_version()[:3]))

        if not latest_version.replace(".", "") <= current_version.replace(".", ""):
            fmts.print_load(
                f"检测到最新版本 {current_version} -> {latest_version}，请及时更新！"
            )
    except KeyError:
        fmts.print_war("获取最新版本失败，请检查网络连接")
    except Exception as err:
        fmts.print_war(f"无法获取最新版本: {err}, 已忽略")


def get_newest_dependency_commit(mirror_src: str) -> str:
    """
    获取最新的 commit

    Args:
        mirror_src (str): like "https://ghproxy.com"
    """
    url = f"https://raw.githubusercontent.com/{TDDEPENDENCY_REPO_RAW}/main/commit"
    return github_get(url, timeout=10).text
