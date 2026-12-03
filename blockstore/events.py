"""离散事件类型常量。协调者与运行时共享, 避免循环导入。"""

# 客户端工作负载
EVENT_WRITE = "write"
EVENT_READ = "read"
# 协调者向副本发起的读请求响应
EVENT_READ_RESP = "read_resp"
# 故障注入 / 恢复
EVENT_FAULT = "fault"
# 网络投递与副本顺序 apply (正常写、修复写共用)
EVENT_DELIVER = "deliver"
EVENT_APPLY = "apply"
# 写多数派超时
EVENT_WRITE_TIMEOUT = "write_timeout"
# 读截止
EVENT_READ_DEADLINE = "read_deadline"
# 异步 scrub
EVENT_SCRUB = "scrub"
# 修复泵 (每个隔离/封锁副本一个周期定时器)
EVENT_REPAIR_PUMP = "repair_pump"
# 周期性对账 (兜住丢消息/掉队块)
EVENT_RECONCILE = "reconcile"
# 收敛采样
EVENT_SAMPLE = "sample"
# 停止
EVENT_STOP = "stop"
