#!/usr/bin/env python3
"""Markdown 안의 상대 링크와 이미지가 실제 파일을 가리키는지 확인한다.

외부 URL(http, https, mailto)과 문서 내 앵커(#...)는 검사 대상이 아니다.
공개 저장소는 구현부를 뺀 상태로 배포되므로, 링크가 비공개 파일을 가리키면
이 검사에서 걸린다.

코드 블록은 먼저 걷어낸다. 걷어내지 않으면 C++ 람다가 링크로 잡힌다.
`[](const auto& x)` 는 마크다운 파서에게도 링크처럼 보이지만 링크가 아니다.
"""
import re
import sys
from pathlib import Path
from urllib.parse import unquote

# ![alt](path) 과 [text](path) 를 함께 잡는다. 제목이 붙은 형태
# [text](path "title") 도 경로까지만 가져온다.
LINK = re.compile(r"!?\[[^\]]*\]\(\s*([^)\s]+)")

FENCE = re.compile(r"^\s*(```+|~~~+)")
INLINE_CODE = re.compile(r"`[^`\n]*`")

SKIP_PREFIX = ("http://", "https://", "mailto:", "#", "tel:", "data:")


def strip_code(text):
    """펜스 코드 블록과 인라인 코드를 빈 줄/빈 문자열로 바꾼다.

    줄 수는 유지해서 오류 메시지의 줄 번호가 어긋나지 않게 한다.
    """
    out = []
    fence = None

    for line in text.split("\n"):
        m = FENCE.match(line)

        if fence is None:
            if m:
                fence = m.group(1)[:3]
                out.append("")
                continue
            out.append(INLINE_CODE.sub("", line))
        else:
            if m and line.strip().startswith(fence):
                fence = None
            out.append("")

    return "\n".join(out)


def main() -> int:
    root = Path(".").resolve()
    docs = sorted(p for p in root.rglob("*.md") if ".git" not in p.parts)

    if not docs:
        print("검사할 Markdown 문서가 없습니다.")
        return 1

    broken = []
    checked = 0

    for md in docs:
        text = strip_code(md.read_text(encoding="utf-8"))
        rel_md = md.relative_to(root).as_posix()

        for raw in LINK.findall(text):
            if raw.startswith(SKIP_PREFIX):
                continue

            # 앵커를 떼고 퍼센트 인코딩을 되돌린다
            target = unquote(raw.split("#", 1)[0])
            if not target:
                continue

            checked += 1

            # 파일명으로 쓸 수 없는 문자가 있으면 OS 가 예외를 던진다.
            # (Windows 의 '<' 등) 그런 경로는 가리키는 파일이 없는 것으로 본다.
            try:
                exists = (md.parent / target).exists()
            except OSError:
                exists = False

            if exists:
                print("  ok      {} -> {}".format(rel_md, raw))
            else:
                print("  BROKEN  {} -> {}".format(rel_md, raw))
                broken.append((rel_md, raw))

    print("---")
    print("문서 {}개, 검사한 링크 {}개, 깨진 링크 {}개".format(
        len(docs), checked, len(broken)))

    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main())
