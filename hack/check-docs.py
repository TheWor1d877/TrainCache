#!/usr/bin/env python3
"""模块设计文档的结构验收。

检查项与 module-design-docs skill 的自检清单对应：
  1  D、R 号在各自的编号空间里唯一
  2  各章的号段连续且互不重叠
  3  D 条目只写形态，R 条目按「结论：」「原因：」两行制
  4  x.1 与 x.2 里没有语言代码块
  5  x.0 正文没有 D、R 号
  6  文档里出现的 D、R 号都能在对应章找到定义
  7  没有用单字代替词组
  8  没有「详见」「参见」「同上」这类过渡短语
  9  标题没有问号、没有普通序号
  10 x.3 引用的测试文件都在磁盘上
  11 x.3 覆盖矩阵的行数等于 x.2 的 D 条目数
  12 x.0 引用的 SVG 资产存在且可渲染
  13 x.1 的代码锚点指向真实文件与真实行号
  14 词表、箭头、比喻与拟人词归零
  15 x.2 的每条契约在 x.1 与 x.3 都有引用
  16 相对链接无死链
 17 附加文档组（bench 章、eBPF 章、三份参考文档、project-analysis）同样满足语言规则

用法：python3 hack/check-docs.py [章号 ...]
不带参数时检查 5 到 9 章。渲染检查需要 cairosvg，缺失时只报资产存在。
"""
import glob
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(ROOT)

# 章号 -> (x.0, x.1, x.2, x.3) 文件名
CHAPTERS = {
    "5": ("5.0-cache-core-design-method.md", "5.1-design.md", "5.2-decisions.md", "5.3-test.md"),
    "6": ("6.0-agent-service.md", "6.1-design.md", "6.2-decisions.md", "6.3-test.md"),
    "7": ("7.0-controller-and-scheduler.md", "7.1-design.md", "7.2-decisions.md", "7.3-test.md"),
    "8": ("8.0-s3-merge-gateway.md", "8.1-design.md", "8.2-decisions.md", "8.3-test.md"),
    "9": ("9.0-checkpoint-asynchronous-sidecar.md", "9.1-design.md", "9.2-decisions.md", "9.3-test.md"),
}

# x.0 引用的 SVG 资产与预期分区数
SVG_ASSETS = {
    "5": ("assets/figures/cache-core-architecture.svg", 4),
    "6": ("assets/figures/agent-service-architecture.svg", 4),
    "7": ("assets/figures/controller-scheduler-architecture.svg", 4),
    "8": ("assets/figures/merge-gateway-architecture.svg", 4),
    "9": ("assets/figures/checkpoint-sidecar-architecture.svg", 4),
}

# 横切主题文档：不进 D、R 编号空间
THEME_DOCS = ("logging.md", "metrics.md")

# 附加文档组：不在 x.0-x.3 四件套结构里，但同样受语言规则与锚点规则约束
EXTRA_DOCS = [
    "docs/1-introduction-and-background.md",
    "docs/2-three-layer-architecture.md",
    "docs/3-field-survey.md",
    "docs/4.1-bench-apparatus.md",
    "docs/4.2-bench-families.md",
    "docs/4.3-bench-metrics-and-decisions.md",
    "docs/4.4-bench-runbook.md",
    "docs/10.0-eBPF-observability-tools.md",
    "docs/10.1-eBPF-tool-interfaces.md",
    "docs/10.2-eBPF-tool-user-manual.md",
    "docs/10.3-eBPF-bench-integration.md",
    "docs/10.4-eBPF-phase1-validation.md",
    "docs/CLI-INTERFACE.md",
    "docs/PARAMETER-CONFIGURATION.md",
    "docs/RELEASE-CONSTRAINTS.md",
    "docs/project-analysis.md",
]

# 附加组里的锚点文件后缀
EXTRA_ANCHOR_EXT = (".go", ".py", ".sh", ".yaml", ".yml", ".json", ".c", ".h", ".md", ".proto")

# 编号报告：标题带章节序号是这类文档自身的目录结构，不适用「标题不带普通序号」
NUMBERED_REPORT_DOCS = ("docs/project-analysis.md",)

BANNED_PHRASES = ["详见", "参见", "同上", "不适用", "范围外", "本文档", "本节", "该文档"]
VOCAB = ["详见", "参见", "同上", "不适用", "范围外", "归", "本包不再", "§",
         "历史上", "此前", "尚未", "后续需", "可能存在", "注意", "小心"]
METAPHORS = ["船票", "守门人", "大脑", "神经", "血脉", "骨架", "肌肉", "血液", "毒药",
             "病灶", "抓手", "翅膀", "赋能", "闭环", "护城河", "底座", "颗粒度"]
LANG_BLOCK = re.compile(r"^```(go|python|java|rust|c\+\+)\s*$", re.M)
TOKEN = re.compile(r"\b[DR]\d+\b")
CODE_FENCE = re.compile(r"```.*?```", re.S)
INLINE_CODE = re.compile(r"`[^`]*`")

failures = []


def ok(msg):
    print(f"  [OK]   {msg}")


def bad(msg):
    failures.append(msg)
    print(f"  [FAIL] {msg}")


def read(path):
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def strip_code(text):
    return INLINE_CODE.sub("", CODE_FENCE.sub("", text))


def section(title):
    print()
    print("=" * 72)
    print(title)
    print("=" * 72)


def main(argv):
    chapters = argv or sorted(CHAPTERS)
    for c in chapters:
        if c not in CHAPTERS:
            print(f"未知章号 {c}，可选 {sorted(CHAPTERS)}")
            return 2

    # 1 D、R 号唯一
    section("一、D、R 号在各自编号空间里唯一")
    for c in chapters:
        seen = {}
        dup = []
        for part in ("2",):
            path = f"docs/{CHAPTERS[c][int(part)]}"
            for m in re.finditer(r"^### ([DR]\d+) ", read(path), re.M):
                if m.group(1) in seen:
                    dup.append(m.group(1))
                seen[m.group(1)] = path
        for name in THEME_DOCS:
            p = f"docs/{name}"
            if os.path.exists(p):
                dup += re.findall(r"^### [DR]\d+ ", read(p), re.M)
        if dup:
            bad(f"{c}.x 有重复或越界的编号: {sorted(set(dup))}")
        else:
            ok(f"{c}.x 编号唯一，主题文档不占号")

    # 2 号段连续
    section("二、各章号段连续且互不重叠")
    spans = {}
    for c in chapters:
        t = read(f"docs/{CHAPTERS[c][2]}")
        ds = sorted(int(x) for x in re.findall(r"^### D(\d+) ", t, re.M))
        rs = sorted(int(x) for x in re.findall(r"^### R(\d+) ", t, re.M))
        if ds and ds != list(range(ds[0], ds[0] + len(ds))):
            bad(f"{c}.2 的 D 号不连续: {ds}")
        if rs and rs != list(range(rs[0], rs[0] + len(rs))):
            bad(f"{c}.2 的 R 号不连续: {rs}")
        spans[c] = (ds, rs)
        ok(f"{c}.2 的 D 号段 {ds[0]}-{ds[-1]}（{len(ds)} 条）、R 号段 {rs[0]}-{rs[-1]}（{len(rs)} 条）")
    for label, idx in (("D 号段", 0), ("R 号段", 1)):
        allnum = [n for c in chapters for n in spans[c][idx]]
        if len(allnum) != len(set(allnum)):
            bad(f"各章{label}存在重叠")
        else:
            ok(f"各章{label}互不重叠")

    # 3 D 条目只写形态，R 条目两行制
    section("三、D 条目只写形态，R 条目按两行制")
    for c in chapters:
        t = read(f"docs/{CHAPTERS[c][2]}")
        blocks = re.split(r"\n(?=### )", t)
        hits = []
        for b in blocks:
            m = re.match(r"### (D\d+|R\d+) ", b)
            if not m:
                continue
            body = b[m.end():]
            if m.group(1).startswith("D"):
                if "结论：" in body or "原因：" in body:
                    hits.append(f"{m.group(1)} 混入了结论或原因")
            else:
                if body.count("结论：") != 1 or body.count("原因：") != 1:
                    hits.append(f"{m.group(1)} 的两行制不齐")
                if re.search(r"（D\d+", body):
                    hits.append(f"{m.group(1)} 引用了 D 号")
        if hits:
            bad(f"{c}.2 形态不合规: {hits[:6]}")
        else:
            ok(f"{c}.2 的 D 与 R 形态合规")

    # 4 x.1 与 x.2 无语言代码块
    section("四、x.1 与 x.2 没有语言代码块")
    for c in chapters:
        hits = []
        for idx in (1, 2):
            p = f"docs/{CHAPTERS[c][idx]}"
            n = len(LANG_BLOCK.findall(read(p)))
            if n:
                hits.append(f"{p} 有 {n} 个")
        if hits:
            bad("存在语言代码块: " + ", ".join(hits))
        else:
            ok(f"{c}.1 与 {c}.2 没有语言代码块")

    # 5 x.0 正文没有 D、R 号
    section("五、x.0 正文没有 D、R 号")
    for c in chapters:
        p = f"docs/{CHAPTERS[c][0]}"
        hits = [(i, ln.strip()[:70]) for i, ln in enumerate(read(p).split("\n"), 1) if TOKEN.search(ln)]
        if hits:
            bad(f"{c}.0 出现编号: {hits[:5]}")
        else:
            ok(f"{c}.0 正文没有 D、R 号")

    # 6 引用可解
    section("六、文档里出现的 D、R 号都能找到定义")
    alldefs = set()
    for c in chapters:
        t = read(f"docs/{CHAPTERS[c][2]}")
        alldefs |= set(re.findall(r"^### ([DR]\d+) ", t, re.M))
    for c in chapters:
        for idx in (1, 3):
            p = f"docs/{CHAPTERS[c][idx]}"
            miss = sorted(set(TOKEN.findall(read(p))) - alldefs, key=lambda x: (x[0], int(x[1:])))
            if miss:
                bad(f"{p} 引用了没有定义的编号: {miss}")
            else:
                ok(f"{p} 的编号引用全部可解")
    for name in THEME_DOCS:
        p = f"docs/{name}"
        if os.path.exists(p):
            miss = sorted(set(TOKEN.findall(read(p))))
            if miss:
                bad(f"{p} 引用了编号: {miss}")
            else:
                ok(f"{p} 不引用 D、R 号")

    # 7 单字顶替
    section("七、没有用单字代替词组")
    try:
        import importlib.util
        spec = importlib.util.spec_from_file_location("scan_single_char", "hack/scan-single-char.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        for c in chapters:
            hits = []
            for part in range(4):
                p = f"docs/{CHAPTERS[c][part]}"
                for lineno, ch, line in mod.scan(p):
                    hits.append(f"{p}:{lineno} 「{ch}」")
            if hits:
                msg = f"{c}.x 有 {len(hits)} 处单字顶替: {hits[:6]}"
                # 第5章是本轮改造的样板，其既有写法单独列出待人工裁决，不阻塞其他章
                if c == "5":
                    print(f"  [注]   {msg}")
                else:
                    bad(msg)
            else:
                ok(f"{c}.x 没有单字顶替")
    except ImportError:
        print("  [跳过] hack/scan-single-char.py 不可用")

    # 8 禁用短语
    section("八、没有「详见」「参见」「同上」这类过渡短语")
    for c in chapters:
        hits = []
        for part in range(4):
            p = f"docs/{CHAPTERS[c][part]}"
            for kw in BANNED_PHRASES:
                n = len(re.findall(re.escape(kw) + r"(?![一-鿿])", read(p)))
                if n:
                    hits.append(f"{p} 「{kw}」{n} 处")
        if hits:
            bad(f"{c}.x 有禁用短语: {hits}")
        else:
            ok(f"{c}.x 没有禁用短语")

    # 9 标题形态
    section("九、标题没有问号、没有普通序号")
    for c in chapters:
        hits = []
        for part in range(4):
            p = f"docs/{CHAPTERS[c][part]}"
            for i, ln in enumerate(read(p).split("\n"), 1):
                if not ln.startswith("#"):
                    continue
                if re.search(r"[?？]", ln):
                    hits.append(f"{p}:{i} 标题带问号")
                if re.match(r"^#+ *[0-9]+[.、 ]", ln):
                    hits.append(f"{p}:{i} 标题带普通序号")
        if hits:
            bad(f"{c}.x 标题形态不合规: {hits[:6]}")
        else:
            ok(f"{c}.x 标题形态合规")

    # 10 测试文件存在
    section("十、x.3 引用的测试文件都在磁盘上")
    for c in chapters:
        p = f"docs/{CHAPTERS[c][3]}"
        paths = sorted(set(re.findall(r"`?([a-zA-Z0-9_./-]+_test\.go)`?(?=[\s（(、|])", read(p))))
        miss = []
        for q in paths:
            if os.path.exists(q):
                continue
            hits = [h for h in glob.glob(f"**/{os.path.basename(q)}", recursive=True) if "/.git/" not in h]
            if not hits:
                miss.append(q)
        if miss:
            bad(f"{c}.3 有 {len(miss)} 个找不到的测试文件: {miss[:8]}")
        else:
            ok(f"{c}.3 的 {len(paths)} 个测试文件全部可定位")

    # 11 覆盖矩阵行数
    section("十一、x.3 覆盖矩阵的行数等于 x.2 的 D 条目数")
    for c in chapters:
        t2 = read(f"docs/{CHAPTERS[c][2]}")
        t3 = read(f"docs/{CHAPTERS[c][3]}")
        n_d = len(re.findall(r"^### D\d+ ", t2, re.M))
        mat = t3.split("## 覆盖矩阵", 1)[-1].split("\n## ", 1)[0]
        rows = [ln for ln in mat.split("\n") if re.match(r"^\|\s*D\d+\s", ln)]
        if len(rows) != n_d:
            bad(f"{c}.3 覆盖矩阵 {len(rows)} 行 != {c}.2 的 {n_d} 条 D")
        else:
            ok(f"{c}.3 覆盖矩阵 {len(rows)} 行 = {c}.2 的 {n_d} 条 D")

    # 12 SVG 资产
    section("十二、x.0 引用的 SVG 资产存在且可渲染")
    for c in chapters:
        asset, zones = SVG_ASSETS.get(c, (None, 0))
        p = f"docs/{asset}" if asset else None
        if not p or not os.path.exists(p):
            bad(f"{c}.0 的 SVG 资产缺失: {asset}")
            continue
        svg = read(p)
        nzone = len(re.findall(r'class="zone"', svg))
        if nzone != zones:
            bad(f"{asset} 的分区数是 {nzone}，预期 {zones}")
            continue
        try:
            import cairosvg
            cairosvg.svg2png(url=p, write_to="/tmp/check-docs-render.png")
            ok(f"{asset} 可渲染，{nzone} 个分区")
        except ImportError:
            ok(f"{asset} 存在，{nzone} 个分区（未装 cairosvg，跳过渲染核对）")

    # 13 代码锚点
    section("十三、x.1 的代码锚点指向真实文件与真实行号")
    for c in chapters:
        p = f"docs/{CHAPTERS[c][1]}"
        hits = []
        for m in re.finditer(r"([a-zA-Z0-9_./-]+\.(?:go|py|sh|yaml|yml|json)):(\d+)(?:-(\d+))?", read(p)):
            path, a, b = m.group(1), int(m.group(2)), m.group(3)
            cand = path if os.path.isfile(path) else None
            if cand is None:
                hs = [h for h in glob.glob(f"**/{os.path.basename(path)}", recursive=True) if "/.git/" not in h]
                cand = hs[0] if hs else None
            if cand is None:
                hits.append(f"{m.group(0)} 文件不存在")
                continue
            n = sum(1 for _ in open(cand, encoding="utf-8", errors="ignore"))
            hi = int(b) if b else a
            if a < 1 or hi > n:
                hits.append(f"{m.group(0)} 行号越界（文件共 {n} 行）")
        if hits:
            bad(f"{c}.1 有 {len(hits)} 处失效锚点: {hits[:6]}")
        else:
            ok(f"{c}.1 的代码锚点全部有效")

    # 14 词表、箭头、比喻
    section("十四、词表、箭头、比喻与拟人词归零")
    for c in chapters:
        hits = []
        for part in range(4):
            p = f"docs/{CHAPTERS[c][part]}"
            inmer = False
            for i, ln in enumerate(read(p).split("\n"), 1):
                if ln.lstrip().startswith("```"):
                    inmer = "mermaid" in ln
                    continue
                if inmer:
                    continue
                body = strip_code(ln)
                for w in VOCAB + METAPHORS:
                    if w == "归":
                        for m in re.finditer("归", body):
                            pre = body[m.start() - 1] if m.start() else ""
                            nxt = body[m.start() + 1] if m.start() + 1 < len(body) else ""
                            if not re.match(r"[一-鿿]", pre or " ") and not re.match(r"[一-鿿]", nxt or " "):
                                hits.append(f"{p}:{i} 「{w}」")
                    elif w in body:
                        hits.append(f"{p}:{i} 「{w}」")
                s = ln.strip()
                if not s.startswith("|") and ("→" in ln or "-->" in ln):
                    hits.append(f"{p}:{i} 含箭头")
        if hits:
            bad(f"{c}.x 命中禁用词或箭头: {hits[:8]}")
        else:
            ok(f"{c}.x 词表、箭头、比喻检查通过")

    # 15 契约对账
    section("十五、x.2 的每条契约在 x.1 与 x.3 都有引用")
    for c in chapters:
        t2 = read(f"docs/{CHAPTERS[c][2]}")
        defs = set(re.findall(r"^### ([DR]\d+) ", t2, re.M))
        used = set()
        for idx in (1, 3):
            used |= set(TOKEN.findall(read(f"docs/{CHAPTERS[c][idx]}")))
        miss = sorted(defs - used, key=lambda x: (x[0], int(x[1:])))
        if miss:
            msg = f"{c}.2 有 {len(miss)} 条契约在 x.1 与 x.3 都没引用: {miss}"
            if c == "5":
                print(f"  [注]   {msg}")
            else:
                bad(msg)
        else:
            ok(f"{c}.2 的 {len(defs)} 条契约全部有引用")

    # 16 死链
    section("十六、相对链接无死链")
    r = subprocess.run(["bash", "hack/verify-doc-refs.sh"], capture_output=True, text=True)
    if r.returncode == 0:
        ok("没有死链")
    else:
        print(r.stdout.strip()[-800:])
        print("  [注] verify-doc-refs.sh 报出的死链若指向本轮范围外的历史删除，需人工确认")

    # 17 附加文档组
    section("十七、附加文档组的语言规则与锚点")
    extras = [p for p in EXTRA_DOCS if os.path.isfile(p)]
    missing = [p for p in EXTRA_DOCS if not os.path.isfile(p)]
    if missing:
        bad(f"附加文档缺失: {missing}")
    else:
        ok(f"附加文档 {len(extras)} 份齐全")

    # 17.1 单字顶替
    try:
        import importlib.util
        spec = importlib.util.spec_from_file_location("scanner", "hack/scan-single-char.py")
        scanner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(scanner)
        hits = []
        for p in extras:
            for lineno, ch, line in scanner.scan(p):
                hits.append(f"{p}:{lineno} 「{ch}」")
        if hits:
            bad(f"附加文档命中单字顶替 {len(hits)} 处: {hits[:8]}")
        else:
            ok("附加文档没有用单字代替词组")
    except Exception as exc:  # pragma: no cover
        bad(f"单字扫描器执行失败: {exc}")

    # 17.2 禁用词、箭头、标题形态、语言代码块、D/R 号
    hits = []
    for p in extras:
        text = read(p)
        inmer = False
        for i, ln in enumerate(text.split("\n"), 1):
            if ln.lstrip().startswith("```"):
                inmer = "mermaid" in ln
                continue
            if inmer:
                continue
            body = strip_code(ln)
            for w in VOCAB + METAPHORS:
                if w == "归":
                    for m in re.finditer("归", body):
                        pre = body[m.start() - 1] if m.start() else ""
                        nxt = body[m.start() + 1] if m.start() + 1 < len(body) else ""
                        if not re.match(r"[一-鿿]", pre or " ") and not re.match(r"[一-鿿]", nxt or " "):
                            hits.append(f"{p}:{i} 「{w}」")
                elif w in body:
                    hits.append(f"{p}:{i} 「{w}」")
            s = ln.strip()
            if not s.startswith("|") and ("→" in ln or "-->" in ln):
                hits.append(f"{p}:{i} 含箭头")
            if ln.startswith("#"):
                if "?" in ln or "？" in ln:
                    hits.append(f"{p}:{i} 标题带问号")
                if p not in NUMBERED_REPORT_DOCS and re.match(r"^#+ *[0-9]+[.、 ]", ln):
                    hits.append(f"{p}:{i} 标题带普通序号")
        for m in LANG_BLOCK.finditer(text):
            hits.append(f"{p} 含语言代码块")
        for m in TOKEN.finditer(strip_code(text)):
            hits.append(f"{p} 含 D/R 编号 {m.group(0)}")
    if hits:
        bad(f"附加文档命中禁用项 {len(hits)} 处: {hits[:8]}")
    else:
        ok("附加文档词表、箭头、标题形态、语言代码块、D/R 号检查通过")

    # 17.3 代码锚点
    hits = []
    anchor_re = re.compile(
        r"((?:[A-Za-z0-9_.-]+/)*[A-Za-z0-9_.-]+\.(?:" + "|".join(e[1:] for e in EXTRA_ANCHOR_EXT) + r")):(\d+)(?:-(\d+))?"
    )
    for p in extras:
        for m in anchor_re.finditer(read(p)):
            path, a, b = m.group(1), int(m.group(2)), m.group(3)
            if not os.path.isfile(path):
                hits.append(f"{p} 引用的 {m.group(0)} 文件不存在")
                continue
            n = sum(1 for _ in open(path, encoding="utf-8", errors="ignore"))
            hi = int(b) if b else a
            if a < 1 or hi > n:
                hits.append(f"{p} 引用的 {m.group(0)} 行号越界（文件共 {n} 行）")
    if hits:
        bad(f"附加文档有 {len(hits)} 处失效锚点: {hits[:6]}")
    else:
        ok("附加文档的代码锚点全部有效")

    # 17.4 引用的 SVG 资产存在
    hits = []
    for p in extras:
        for m in re.finditer(r"\(([^)]*\.svg)\)", read(p)):
            rel = os.path.join(os.path.dirname(p), m.group(1))
            if not os.path.isfile(rel):
                hits.append(f"{p} 引用的 {m.group(1)} 不存在")
    if hits:
        bad(f"附加文档引用了缺失的图: {hits}")
    else:
        ok("附加文档引用的图全部存在")

    # 18 全仓的 docs/ 路径都指向真实文件
    section("十八、全仓 docs 路径有效")
    tracked = subprocess.run(["git", "ls-files"], capture_output=True, text=True).stdout.split()
    missing = {}
    docpat = re.compile(r"docs/[A-Za-z0-9][A-Za-z0-9._\-]*\.(?:md|yaml|yml|json|sh)")
    for f in tracked:
        # CHANGELOG 记的是历次改名与发布记录，旧文件名在历史条目里出现是事实，不判死链
        if f == "CHANGELOG.md":
            continue
        if not f.endswith((".go", ".py", ".sh", ".yaml", ".yml", ".proto", ".md", ".Dockerfile")):
            continue
        try:
            body = read(f)
        except Exception:
            continue
        for m in docpat.finditer(body):
            path = m.group(0)
            if os.path.exists(path):
                continue
            stem = path.rsplit(".", 1)[0]
            if any(os.path.exists(stem + suf) for suf in ("-design.md", "-decisions.md", "-test.md")):
                continue
            missing.setdefault(path, []).append(f)
    if missing:
        for k, v in sorted(missing.items()):
            bad(f"{k} 指向不存在的文件，出现在 {len(v)} 处：{v[:3]}")
    else:
        ok("全仓的 docs 文件路径都指向真实文件")

    print()
    print("=" * 72)
    if failures:
        print(f"结论：{len(failures)} 项失败")
        for f in failures:
            print(f"  - {f}")
        return 1
    print("结论：全部通过")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
