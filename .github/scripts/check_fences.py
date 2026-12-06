#!/usr/bin/env python3
"""Markdown 코드 블록의 펜스가 짝이 맞는지, 줄에 홀로 있는지 확인한다.

깨진 펜스는 GitHub 에서 조용히 잘못 렌더된다. 산문이 코드로 보이거나
반대가 되는데, 오류가 뜨지 않으니 문서를 끝까지 읽어보지 않으면 모른다.

실제로 걸린 사례가 있다. 손상된 한글 주석이 줄바꿈을 삼켜 닫는 펜스가
코드 줄 끝에 붙어버렸고, 그 뒤 문서 전체의 코드 블록 경계가 뒤집혔다.

    server.Listen(25);  // 포트 25에서 메일 수신 대기```

블록 인용(`> ```cpp`) 안의 펜스는 정상이므로 인용 표시는 먼저 걷어낸다.
"""
import re
import sys
from pathlib import Path

FENCE_ONLY = re.compile(r"^(```+|~~~+)\s*\S*\s*$")
HAS_FENCE = re.compile(r"(```+|~~~+)")
QUOTE = re.compile(r"^\s*(>\s?)+")


def check(md, root):
    lines = md.read_text(encoding="utf-8").split("\n")
    rel = md.relative_to(root).as_posix()

    problems = []
    fence = None
    opened_at = None
    count = 0

    for lineno, raw in enumerate(lines, 1):
        line = QUOTE.sub("", raw).strip()

        if not HAS_FENCE.search(line):
            continue

        # 인라인 코드가 아니라 펜스라면 그 줄에 홀로 있어야 한다
        if not FENCE_ONLY.match(line):
            # ``` 세 개 이상이 줄 중간에 있으면 붙어버린 것으로 본다
            problems.append((lineno, "펜스가 줄 끝/중간에 붙어 있습니다", raw.strip()))
            continue

        count += 1
        mark = HAS_FENCE.search(line).group(1)[:3]

        if fence is None:
            fence, opened_at = mark, lineno
        elif line.startswith(fence):
            fence, opened_at = None, None

    if fence is not None:
        problems.append((opened_at, "이 블록이 닫히지 않았습니다", lines[opened_at - 1].strip()))

    return rel, count, problems


def main() -> int:
    root = Path(".").resolve()
    docs = sorted(p for p in root.rglob("*.md") if ".git" not in p.parts)

    if not docs:
        print("검사할 Markdown 문서가 없습니다.")
        return 1

    total = 0
    failed = 0

    for md in docs:
        rel, count, problems = check(md, root)
        total += count

        if not problems:
            print("  ok      {}  (펜스 {}개)".format(rel, count))
            continue

        failed += 1
        for lineno, why, text in problems:
            print("  FAIL    {}:{}  {}".format(rel, lineno, why))
            print("          {}".format(text[:120]))

    print("---")
    print("문서 {}개, 펜스 {}개, 문제 있는 문서 {}개".format(len(docs), total, failed))

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
