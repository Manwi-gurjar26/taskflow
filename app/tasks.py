import random
import time
from typing import Any, Callable


def send_email(to: str, subject: str = "Hello") -> dict[str, Any]:
    time.sleep(random.uniform(0.05, 0.3))
    return {"sent_to": to, "subject": subject}


def resize_image(path: str = "image.png") -> dict[str, Any]:
    time.sleep(random.uniform(0.1, 0.5))
    return {"resized": path}


def sleep_task(seconds: float = 1.0) -> dict[str, Any]:
    time.sleep(seconds)
    return {"slept": seconds}


TASK_REGISTRY: dict[str, Callable[..., Any]] = {
    "send_email": send_email,
    "resize_image": resize_image,
    "sleep_task": sleep_task,
}
