"""无网络渲染容器的标准输入输出协议。"""

import base64
import json
import sys


def main():
    from playwright.sync_api import sync_playwright

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        context = browser.new_context(service_workers="block", accept_downloads=False)
        page = context.new_page()

        def handle(route):
            req = route.request
            if (
                req.method != "GET"
                or req.resource_type
                not in {"document", "stylesheet", "script", "xhr", "fetch"}
                or req.frame.page != page
            ):
                route.abort()
                return
            sys.stdout.write(
                json.dumps({"url": req.url, "document": req.is_navigation_request()})
                + "\n"
            )
            sys.stdout.flush()
            result = json.loads(sys.stdin.readline())
            if result:
                route.fulfill(
                    content_type=result["type"],
                    headers=result["headers"],
                    body=base64.b64decode(result["data"]),
                )
            else:
                route.abort()

        context.route("**/*", handle)
        page.goto(sys.argv[1], wait_until="networkidle", timeout=40000)
        html = page.content()
        if len(html.encode()) <= 2_000_000:
            sys.stdout.write(json.dumps({"html": html}, ensure_ascii=False) + "\n")
            sys.stdout.flush()
        browser.close()


if __name__ == "__main__":
    main()
