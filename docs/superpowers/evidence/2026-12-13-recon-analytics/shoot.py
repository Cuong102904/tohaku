"""Screenshots of the Dagster UI through headless Chrome (CDP). Dismisses the community modal
by setting its localStorage flag first. usage: shoot.py <out.png> <url> [wait_s]   (Dagster UI on port 3110)"""

import asyncio, base64, json, subprocess, sys, time, urllib.request
import websockets

out, url = sys.argv[1], sys.argv[2]
wait = float(sys.argv[3]) if len(sys.argv) > 3 else 8
proc = subprocess.Popen(["/usr/bin/google-chrome", "--headless=new", "--no-sandbox", "--hide-scrollbars",
                         "--remote-debugging-port=9333", "--window-size=1600,1000", "--user-data-dir=/tmp/claude-1000/s/678558616350/scratchpad/chrome-prof", "about:blank"],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    for _ in range(50):
        try:
            tabs = json.load(urllib.request.urlopen("http://127.0.0.1:9333/json"))
            break
        except Exception:
            time.sleep(0.3)
    ws_url = [t for t in tabs if t["type"] == "page"][0]["webSocketDebuggerUrl"]

    async def main():
        async with websockets.connect(ws_url, max_size=None) as ws:
            n = 0
            async def call(method, **params):
                nonlocal n
                n += 1
                await ws.send(json.dumps({"id": n, "method": method, "params": params}))
                while True:
                    msg = json.loads(await ws.recv())
                    if msg.get("id") == n:
                        return msg.get("result")
            await call("Emulation.setDeviceMetricsOverride", width=1600, height=1000, deviceScaleFactor=1, mobile=False)
            await call("Page.navigate", url="http://127.0.0.1:3110/overview")
            await asyncio.sleep(3)
            await call("Runtime.evaluate", expression="localStorage.setItem('communityNux','\"1\"')")
            await call("Page.navigate", url=url)
            await asyncio.sleep(wait)
            r = await call("Page.captureScreenshot", format="png")
            open(out, "wb").write(base64.b64decode(r["data"]))
    asyncio.run(main())
finally:
    proc.terminate()
