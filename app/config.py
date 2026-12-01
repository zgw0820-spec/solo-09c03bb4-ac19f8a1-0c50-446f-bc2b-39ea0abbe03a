"""运行参数，全部可用环境变量覆盖，便于测试时加速。"""
import os

DATA_DIR = os.getenv("DATA_DIR", os.path.join(os.getcwd(), "data"))
BASE_IMAGE_PATH = os.path.join(DATA_DIR, "base.jpg")
OUTPUT_DIR = os.path.join(DATA_DIR, "outputs")

BASE_WIDTH = int(os.getenv("BASE_WIDTH", "1600"))
BASE_HEIGHT = int(os.getenv("BASE_HEIGHT", "1000"))
BASE_SEED = int(os.getenv("BASE_SEED", "20261201"))

# 每道工序的模拟耗时（秒），真实 Pillow 加工前后仍会 sleep 以便观察调度
OP_DELAY = float(os.getenv("OP_DELAY", "0.5"))
# 工作器轮询间隔
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "0.15"))

# 调度名额：出图台同时最多跑两道工序；两个名额都可用于出图（deliver）。
# 裁切/校色属于准备工序，合计至多占一个名额，另一个名额始终留给可并行的出图。
MAX_CONCURRENT_OPS = int(os.getenv("MAX_CONCURRENT_OPS", "2"))
MAX_SHARED_OPS = int(os.getenv("MAX_SHARED_OPS", "1"))

# 出图尺寸（最长边像素）
THUMBNAIL_MAX_SIDE = int(os.getenv("THUMBNAIL_MAX_SIDE", "320"))
PREVIEW_MAX_SIDE = int(os.getenv("PREVIEW_MAX_SIDE", "960"))

# 故障注入（默认关闭）：FAULT_CROP=1 时所有裁切报错；
# 或用 FAULT_CROP_REGION=r1 只让指定区域的裁切报错。
# 仅用于演示/验证“报错归还名额、下游级联失败、其他工单继续派工”。
FAULT_CROP = os.getenv("FAULT_CROP", "0") == "1"
FAULT_CROP_REGION = os.getenv("FAULT_CROP_REGION", "").strip()
