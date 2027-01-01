"""Per-resource diagnostics shared by immediate and deferred runway deliveries."""
import re


class RecoveryLog:
    def __init__(self, steps=None, save=None):
        self.steps = steps if steps is not None else []
        self.save = save

    async def add(self, method, result=None) -> str:
        if isinstance(result, BaseException):
            detail = str(getattr(result, "message", None) or result).strip()
            result = f"{type(result).__name__} ({detail})" if detail else type(result).__name__
        step = f"{method}：{result}" if result else method
        step = re.sub(r"\d{5,}:[\w-]{20,}", "[bot token]", " ".join(step.split()))
        self.steps.append(step)
        if self.save is not None:
            try:
                await self.save(step)
            except Exception as exc:
                print(f"[TAKEOFF] 無法保存取件紀錄 ({type(exc).__name__})", flush=True)
        return step

    def print_failure(self, key, reason=None, *, uncertain=False):
        history = " → ".join(self.steps) or "無已保存的取件紀錄"
        reason = reason or (self.steps[-1] if self.steps else "未取得資源")
        status = "送達未確認" if uncertain else "資源取得失敗"
        print(f"[TAKEOFF] {status} {key}\n已嘗試：{history}\n最後原因：{reason}", flush=True)
