# funread

[FunRead](https://github.com/farfarfun-read) 阅读生态的 Python 核心库，负责 Legado 兼容书源与 RSS 订阅源的规则解析、采集调度、校验评分与阅读服务层能力。

## 生态定位

- **核心库（本仓库）**：规则引擎、书源模型、采集管理与阅读业务逻辑
- **后端服务**：[funread-api](https://github.com/farfarfun-read/funread-api)（基于本库暴露自托管 REST API）
- **B 端管理台**：[funread-web](https://github.com/farfarfun-read/funread-web)（书源采集、候选源池与人员管理）
- **C 端阅读端**：[funread-client](https://github.com/farfarfun-read/funread-client)（Flutter 全平台阅读器，含 Web 浏览器 / 移动 / 桌面）
- **单机离线 Android**：[funread-app](https://github.com/farfarfun-read/funread-app)（纯本地 Android 离线阅读器，无需服务端）
- **书源快照分发**：[funread-cache](https://github.com/farfarfun-read/funread-cache)（公开书源与 RSS 订阅源快照）

参考资料：[源仓库](http://www.yckceo1.com/) · [Legado 规则说明](https://alanskycn.gitee.io/teachme/)

## 安装

```bash
uv add funread
```

## 最小示例

```python
from funread.legado.manage.source.storage import compute_url_md5

print(compute_url_md5("https://example.com/source.json"))
```

---

## 关于 farfarfun

[farfarfun](https://github.com/farfarfun) 是一个专注于实用工具库的开源组织，
涵盖云存储、数据处理、AI、多媒体与开发工具链等方向。

- 🏠 组织主页：<https://github.com/farfarfun>
- 📚 阅读生态：<https://github.com/farfarfun-read>
- 📦 PyPI：<https://pypi.org/user/niuliangtao/>
- 📧 联系：farfarfun@qq.com

本项目基于 [MIT](LICENSE) 协议开源。
