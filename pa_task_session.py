"""PA 通道的 ChatSession 形状适配器。

catchup 的会话编排（续聊/补聊/切聊、断点、工具契约）只依赖 ChatSession 的
``metadata`` 和 ``send_message`` 两个接口。这里把 PA 通道包成同样的形状，
上层代码不需要区分底层走的是 StreamGenerate 还是 processSession。

PA 的续聊锚点是上一轮的 ``[cid, rid, rcid]``（写入 inner[2]），
和问答链路完全一致，所以 catchup 存的 metadata 可以直接复用。
"""

from __future__ import annotations

import logging
from typing import Any, List

logger = logging.getLogger(__name__)


class PaTaskSession:
	"""把 ``pa_task_client.generate_task`` 包成 ChatSession 的形状。"""

	def __init__(
		self,
		client: Any,
		*,
		model_header_json: str = "",
		model_hash: str = "",
		language: str = "zh-CN",
		mode: int = 1,
		think: int = 1,
		gem: str = "",
		metadata: Any = None,
	) -> None:
		self.geminiclient = client
		self.last_output = None
		self._header = model_header_json
		self._hash = model_hash
		self._language = language
		self._mode = mode
		self._think = think
		self._gem = gem
		self._metadata: List[Any] = list(metadata or [])

	@property
	def metadata(self) -> List[Any]:
		return list(self._metadata)

	@metadata.setter
	def metadata(self, value: Any) -> None:
		self._metadata = list(value or [])

	@property
	def cid(self) -> str:
		return self._metadata[0] if len(self._metadata) > 0 else ""

	@property
	def rid(self) -> str:
		return self._metadata[1] if len(self._metadata) > 1 else ""

	@property
	def rcid(self) -> str:
		return self._metadata[2] if len(self._metadata) > 2 else ""

	async def send_message(
		self,
		prompt: str,
		files: Any = None,
		temporary: bool = False,
		deep_research: bool = False,
		extended_thinking: bool = False,
		**kwargs: Any,
	) -> Any:
		"""发一次 Task；返回值形状对齐 ModelOutput（text / thoughts / metadata）。"""
		from pa_task_client import generate_task

		call_kwargs = {
			"model_header_json": self._header,
			"model_hash": self._hash,
			"language": self._language,
			"mode": self._mode,
			"think": self._think,
			"gem": self._gem,
			"metadata": tuple(self._metadata[:3]) if self._metadata else (),
		}
		if files:
			call_kwargs["files"] = list(files)
		if kwargs.get("on_sent") is not None:
			call_kwargs["on_sent"] = kwargs["on_sent"]
		if kwargs.get("timeout") is not None:
			call_kwargs["timeout"] = kwargs["timeout"]
		output = await generate_task(self.geminiclient, prompt, **call_kwargs)
		# 上游可能只回 cid，后续轮次按实际拿到的补齐，不要拿旧值覆盖
		self._metadata = list(getattr(output, "metadata", None) or [])
		self.last_output = output
		return output
