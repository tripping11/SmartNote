---
name: cloud-edge-context
description: Project specifications, architectural philosophy, and functional modules for the Cloud-Edge Collaborative Knowledge Agent. usage: context-awareness
---

# 项目规格说明书：Cloud-Edge Collaborative Knowledge Agent

**(基于端云协同架构的自进化知识智能体)**

## 1. 项目愿景 (Project Vision)

构建一个**“重客户端、强云端”的智能知识中间件。该系统旨在解决个人知识库“检索僵化”和“维护困难”的两大痛点。

它不依赖单纯的云端托管，而是通过本地的高性能并发索引与云端的深度逻辑推理**相结合，实现从“被动查阅”到“主动教学与进化”的范式转变，同时在架构层面严格保障数据的一致性与用户的主权。

---

## 2. 核心架构哲学 (Architectural Philosophy)

本项目采用 **Latency-Knowledge Split Architecture (时延-知识分离架构)**，通过明确的职责边界来平衡性能、隐私与智能：

- **本地 (The Edge - OS/Infra Heavy):**
    
    - **定位**: 聚焦于 **Privacy-Sensitive (隐私敏感)** 与 **Latency-Critical (低延迟)** 任务。
        
    - **职责**: 承担所有 I/O 密集型操作（文件扫描）、状态管理（一致性校验）、以及基础的向量计算。确保用户隐私数据在未经清洗前不出域，且索引更新毫秒级响应。
        
- **云端 (The Cloud - Reasoning Heavy):**
    
    - **定位**: 聚焦于 **World-Knowledge (世界知识)** 与 **Reasoning-Heavy (深度推理)** 任务。
        
    - **职责**: 利用大模型的长上下文窗口（Long Context Window），执行查询意图的拆解、跨文档的知识关联、以及复杂的结构化合并（Structured Merge）。
        

---

## 3. 功能模块详解 (Functional Modules)

### 模块一：高性能并发索引器 (The High-Concurrency Indexer)

_展示点：Operating Systems (Concurrency, I/O, File Systems)_

- **F1. 并发扫描流水线 (Producer-Consumer Pipeline)**
    
    - **原理**: 分离 I/O 读取（Producer）与 哈希计算/预处理（Consumer）。
        
    - **功能**: 建立线程池，并行处理 Markdown 文件读取，最大化磁盘 I/O 吞吐量，避免单线程阻塞。
        
- **F2. 增量状态机 (Incremental State Machine)**
    
    - **原理**: 缓存失效 (Cache Invalidation) 与 Merkle Hash。
        
    - **功能**: 维护本地注册表 (Registry)，记录文件内容的哈希指纹。仅当指纹变化时，将文件状态标记为 `DIRTY` 并触发重索引，大幅降低算力浪费。
        
- **F3. 原子化元数据存储 (Atomic Metadata Storage)**
    
    - **原理**: ACID 事务特性。
        
    - **功能**: 确保索引状态的更新（写入 SQLite/JSON）是原子操作，防止程序崩溃导致索引文件损坏。
        

### 模块二：混合检索引擎 (The Hybrid Retrieval Engine)

_展示点：AI Fundamentals (Vector Space, Search Algorithms)_

- **F4. 本地向量嵌入 (Local Vector Embedding)**
    
    - **原理**: 稠密向量空间 (Dense Vector Space)。
        
    - **功能**: 在本地运行轻量级 Embedding 模型，将文本转化为高维向量。
        
- **F5. 双路召回与融合 (Dual-Path Retrieval & Fusion)**
    
    - **原理**: 稀疏检索 (BM25) + 稠密检索 (Cosine Similarity) + 倒数排名融合 (RRF)。
        
    - **功能**: 同时检索“关键词”（精准匹配）和“语义”（模糊匹配），解决单一模型无法覆盖专有名词的缺陷。
        
- **F6. 隐私清洗管道 (PII Sanitization Pipeline)**
    
    - **原理**: 正则表达式 + NER (命名实体识别)。
        
    - **功能**: 在任何数据离开本地发送给云端之前，强制通过清洗管道，自动遮蔽 Email、IP、Phone 等敏感信息。
        

### 模块三：云端逻辑编排器 (The Cloud Orchestrator)

_展示点：LLM Application (Prompt Engineering, Context Management)_

- **F7. 意图分解与扩展 (Query Decomposition)**
    
    - **功能**: 在检索前，将用户 Query 发送给云端，拆解出“前置知识”或“相关概念”。解决“用户不知道自己不知道什么”的冷启动检索问题。
        
- **F8. 零样本教学生成 (Zero-Shot Context Generation)**
    
    - **功能**: 当本地检索命中率低（用户从未涉足该领域）时，构造特殊的 System Prompt，指示云端 AI 基于用户的技术栈偏好（Metadata），生成一段“入门导读”作为上下文。
        
- **F9. 结构化合并 (Structured Merge)**
    
    - **原名**: 智能笔记突变
        
    - **功能**: 将检索到的 **“旧笔记全文”** 与 **“新对话日志”** 同时发送给云端。指示 AI 识别增量信息，在保留原笔记结构（标题、链接）的前提下，将新知识**非破坏性地**插入或重写。
        

### 模块四：安全交互控制台 (The Safety Console)

_展示点：System Design (Consistency, User Control)_

- **F10. 乐观锁冲突检测 (Optimistic Locking)**
    
    - **原理**: 并发控制 (Concurrency Control)。
        
    - **功能**: 在发送给云端时记录文件版本。在写入回本地时，检查本地文件是否被其他进程修改。如果版本不一致，阻断写入并提示冲突，防止数据覆盖。
        
- **F11. 差异可视化 (Diff Visualization)**
    
    - **原理**: Myers Diff Algorithm。
        
    - **功能**: 计算并高亮展示 `Old_Note` 与 `New_Note` 之间的文本差异，供用户审阅。
        
- **F12. 快照与回滚 (Snapshot & Rollback)**
    
    - **功能**: 每次写入前自动创建文件快照。提供“时间机器”功能，允许一键撤销 AI 的修改。
        

---

## 4. 关键数据流 (Critical Data Flows)

### 场景 A：从未知到已知 (The Learning Loop)

1. **Input**: 用户提问 "如何配置 Webpack?" (假设本地无记录)。
    
2. **Cloud**: 意图分解 -> "需要查询 Node.js 及前端工程化概念"。
    
3. **Local**: 混合检索 -> 命中 `Node.js基础.md`。
    
4. **Cloud**: 零样本教学 -> 生成 "基于 Node.js 视角的 Webpack 入门导读"。
    
5. **Output**: 上下文注入剪贴板 -> 用户获得定制化辅助。
    

### 场景 B：知识内化与进化 (The Evolution Loop)

1. **Input**: 用户提交一段关于 "Webpack Loader 配置" 的对话日志。
    
2. **Local**: 检索关联笔记 -> 找到 `Webpack入门.md`。
    
3. **Local**: **PII 清洗** -> 遮蔽敏感路径/IP。
    
4. **Cloud**: **结构化合并** -> 读取旧笔记 + 新对话 -> 生成包含新 Loader 章节的完整笔记。
    
5. **Local**: **乐观锁检查** (文件未被修改) -> **Diff 展示** -> 用户确认 "Merge"。
    
6. **Local**: **原子写入** -> 更新文件 -> 触发索引器增量更新。
    

---

## 5. 学术与工程价值 (Academic & Engineering Value)

此项目设计专门用于证明以下能力：

1. **Operating Systems**:
    
    - 通过 **Producer-Consumer** 模型展示对并发与吞吐量的理解。
        
    - 通过 **Optimistic Locking** 和 **Atomic Writes** 展示对文件系统一致性和竞态条件的解决能力。
        
2. **Artificial Intelligence**:
    
    - 通过 **Hybrid Retrieval (Sparse + Dense)** 展示对向量空间及传统搜索算法的理解。
        
    - 通过 **Structured Merge** 展示对 LLM 可控性（Controllability）与 Prompt Engineering 的掌握。
        
3. **System Architecture**:
    
    - 通过 **Latency-Knowledge Split** 展示在隐私、成本、性能与智能之间进行 Trade-off 分析的能力。
