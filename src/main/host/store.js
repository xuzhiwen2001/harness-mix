const { promises: fs } = require("node:fs");
const path = require("node:path");

/** 线程记录的 JSON 持久化：折叠排队保存 + tmp 文件原子替换，避免中间状态内存堆积 */
class Store {
  constructor(directory, filename = "threads.json", options = {}) {
    this.directory = directory;
    this.file = path.join(directory, filename);
    this.schemaVersion = options.schemaVersion ?? null;
    this.serialize = options.serialize ?? ((value) => value);
    this.deserialize = options.deserialize ?? ((value) => value);
    this.backup = options.backup === true;
    this.backupPending = false;
    this.writing = false;
    this.pendingData = null;
    this.pendingResolvers = [];
    this.pendingRejecters = [];
  }

  async load() {
    if (this.writing || this.pendingData) {
      await new Promise((resolve, reject) => {
        this.pendingResolvers.push(resolve);
        this.pendingRejecters.push(reject);
      });
    }
    await fs.mkdir(this.directory, { recursive: true });
    try {
      const parsed = JSON.parse(await fs.readFile(this.file, "utf8"));
      if (!Array.isArray(parsed) && this.schemaVersion != null && parsed?.schemaVersion !== this.schemaVersion) {
        throw new Error(`Unsupported thread store schema: ${parsed?.schemaVersion ?? 'missing'}; original file preserved`);
      }
      const threads = Array.isArray(parsed) ? parsed : parsed?.threads;
      if (!Array.isArray(threads)) throw new Error('Invalid thread store; original file preserved');
      if (this.backup && Array.isArray(parsed)) this.backupPending = true;
      return threads.map((thread) => this.deserialize(thread));
    } catch (error) {
      if (error.code === 'ENOENT') return [];
      throw error;
    }
  }

  save(threads) {
    // Capture the serializable projection now. Callers may release heavyweight
    // in-memory checkpoint fields immediately after save() returns.
    this.pendingData = threads.map((value) => this.serialize(value));
    const promise = new Promise((resolve, reject) => {
      this.pendingResolvers.push(resolve);
      this.pendingRejecters.push(reject);
    });
    void this.#drain();
    return promise;
  }

  async #drain() {
    if (this.writing) return;
    this.writing = true;
    let lastError;
    while (this.pendingData) {
      const data = this.pendingData;
      this.pendingData = null;
      const resolvers = this.pendingResolvers;
      const rejecters = this.pendingRejecters;
      this.pendingResolvers = [];
      this.pendingRejecters = [];
      const tmpFile = `${this.file}.${Date.now()}.${Math.random().toString(36).slice(2)}.tmp`;
      try {
        const payload = this.schemaVersion == null
          ? data
          : { schemaVersion: this.schemaVersion, savedAt: Date.now(), threads: data };
        const contents = JSON.stringify(payload, null, 2);
        await fs.mkdir(this.directory, { recursive: true });
        await fs.writeFile(tmpFile, contents);
        if (this.backupPending) {
          await fs.copyFile(this.file, `${this.file}.bak`).catch((error) => {
            if (error.code !== 'ENOENT') throw error;
          });
        }
        for (let attempt = 0; ; attempt++) {
          try { await fs.rename(tmpFile, this.file); break; }
          catch (error) {
            if (!['EPERM', 'EACCES', 'EBUSY'].includes(error.code) || attempt === 9) throw error;
            await new Promise(resolve => setTimeout(resolve, 50));
          }
        }
        this.backupPending = false;
        lastError = undefined;
        for (const r of resolvers) r();
      } catch (error) {
        lastError = error;
        await fs.unlink(tmpFile).catch(() => {});
        for (const r of rejecters) r(error);
      }
    }
    this.writing = false;
    // 写入窗口内新排队的 load：drain 进入循环后才 push 进 pendingResolvers，
    // 不会被上面的 resolvers 捕获。此刻全部已提交写入都已落盘，直接放行；
    // 否则晚到 waiter 会挂到下一次 save 才被顺带释放——没有后续写入时就是
    // 永久死等（协作测试曾因此整体挂死：reconcile 让 teamStore.load 的频率
    // 变成每次团队调用一次，踩中此窗口只是时间问题）。
    const lateResolvers = this.pendingResolvers.splice(0);
    const lateRejecters = this.pendingRejecters.splice(0);
    if (lastError) for (const r of lateRejecters) r(lastError);
    else for (const r of lateResolvers) r();
  }
}

module.exports = { Store };
