---
---

# Does Rotating Your Proxy Fix HTTP 429? A Bounded Retry Pattern in Python
A public-data collection job starts receiving `429 Too Many Requests`. The proxy connection still works. Some requests succeed, others fail, and the obvious next experiment is to change the exit IP.

That experiment can change the symptom without explaining the cause. If the site applies a limit to a credential, cookie, or shared service quota, a new address may leave the relevant limit untouched. If your workers immediately repeat their requests, they also create more traffic while the service is asking them to slow down.

The practical question is how to make the collection job respond predictably: recognize the failure, respect the server's waiting instruction, keep a small retry budget, and return control to the scheduler when the job should stop.

This tutorial implements that behavior for a single HTTP GET through a configured proxy. It includes a runnable Python example and explains how to extend the pattern to a larger collection workflow.

## What a 429 response actually tells you

[RFC 6585, section 4](https://www.rfc-editor.org/rfc/rfc6585.html#section-4) defines 429 as too many requests in a given period. It deliberately leaves the user identification and counting mechanism open. Its examples include authentication credentials and stateful cookies.

An exit IP is therefore one possible input to a rate-limit decision. A response code alone does not tell you whether changing it will change the decision.

Consider a regional price-monitoring task. You want the price of a product in one market, and several workers share the same task queue. Rotating every failed request can make it harder to compare observations if the effective location changes. Meanwhile, all workers may continue using the same cookie or credential, keeping the original rate-limit condition in place.

Keep the market and session requirements stable while you investigate. Record the task's intended region, response status, attempt count, and waiting decision. These observations are more useful than a log that only says a different proxy was tried.

## Separate access, proxy authentication, and rate limiting

Three response codes frequently get collapsed into a generic proxy-failed category. They lead to different actions.

| Signal                               | What it tells you                                            | First action in this example                             |
| ------------------------------------ | ------------------------------------------------------------ | -------------------------------------------------------- |
| HTTP 403                             | The responding server understood the request and refuses to fulfill it | Stop and inspect access requirements and request context |
| HTTP 407                             | Proxy authentication is required                             | Stop and inspect proxy authorization                     |
| HTTP 429                             | The responding service is reporting too many requests        | Evaluate `Retry-After` and the retry budget              |
| Proxy connection or tunnel exception | A usable target response was not obtained through the proxy  | Stop and inspect connection settings                     |

The meanings of 403 and 407 come from [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html). The status code does not establish every underlying cause. A 403 can come from an access policy or an intermediary; it does not prove the exit address is defective.

There is also a useful implementation detail: when an HTTPS proxy tunnel fails, Requests may raise `ProxyError` instead of returning a Response object containing 407. Inspect the proxy configuration through a controlled diagnostic process in that case. Do not print raw exception messages that could expose credentials.

## Treat Retry-After as a waiting instruction

`Retry-After` can contain a number of seconds or an HTTP date. Both forms are described in [RFC 9110, section 10.2.3](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3).

If the server asks for 120 seconds and your worker can only wait 30 seconds, stopping is the useful outcome. Cutting that instruction down to 30 seconds and sending again would ask too early.

The example adds a small positive random delay after the requested wait. When the header is absent, it uses a short exponential fallback. An invalid header stops the job for review instead of silently substituting an arbitrary delay.

HTTP dates depend on clock accuracy. Keep worker clocks synchronized. A production scheduler can also preserve the raw header and response receipt time for diagnosing clock differences.

## Make the retry policy explicit

The code below uses one retry owner: the application loop. Adapter retries are disabled so an additional retry layer does not silently multiply the visible attempt count.

| Setting                          | Example value                                   | Purpose                                                      |
| -------------------------------- | ----------------------------------------------- | ------------------------------------------------------------ |
| Maximum attempts                 | 3, including the first request                  | Bound request amplification                                  |
| Maximum individual wait          | 30 seconds                                      | Return long delays to a scheduler                            |
| Total intentional waiting budget | 60 seconds                                      | Limit time spent sleeping in this worker                     |
| Connection/read timeout          | 5 / 15 seconds                                  | Bound connection establishment and intervals waiting for reads |
| Redirect handling                | Disabled                                        | Keep the example's request destination explicit              |
| Successful response inspection   | First nonempty decoded chunk, up to 1,024 bytes | Demonstrate response handling without downloading the full page |

The waiting budget excludes network time. Requests timeouts are not a total wall-clock deadline for the entire job. The returned preview length is also not a measurement of billable proxy traffic: headers, connection overhead, compressed transfer sizes, and other data are outside that value.

For a larger application, [urllib3's Retry configuration](https://urllib3.readthedocs.io/en/stable/reference/urllib3.util.html) is another option. Keep retry ownership visible even when a library handles it.

## Run the example

Use Python 3.10 or later and install Requests in your project environment:

```powershell
python -m pip install requests
```

Save the code below as `bounded_proxy_get.py`. Set a permitted public target and a complete HTTP(S) proxy URL supplied by your provider:

```powershell
$env:TARGET_URL = 'https://example.com/'
$env:PROXY_URL = 'http://YOUR_PROXY_HOST:YOUR_PROXY_PORT'
python .\bounded_proxy_get.py
```

These are placeholders. If proxy authentication is required, use the provider's actual connection format. Keep secrets out of the repository, screenshots, and command history. Supply sensitive values through your local secret-management process.

The [Requests proxy documentation](https://requests.readthedocs.io/en/latest/user/advanced/#proxies) explains explicit proxy mappings. This script maps both destination schemes to the configured proxy and disables automatic environment settings. It explicitly honors `REQUESTS_CA_BUNDLE` and otherwise leaves TLS verification enabled. It does not implement SOCKS support.

```python
import os
import random
import re
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit

import requests
from requests.adapters import HTTPAdapter


class StopJob(Exception):
    pass


def retry_delay(value, attempt, now=None):
    if value is None:
        base = 2 ** (attempt - 1)
    else:
        value = value.strip()
        if len(value) > 128:
            raise StopJob("Invalid Retry-After; review before rescheduling.")
        if re.fullmatch(r"[0-9]+", value):
            base = int(value)
        else:
            try:
                date = parsedate_to_datetime(value)
                if date.tzinfo is None:
                    raise ValueError("Timezone required")
                base = max(0.0, (date - (now or datetime.now(timezone.utc))).total_seconds())
            except (TypeError, ValueError, OverflowError):
                raise StopJob("Invalid Retry-After; review before rescheduling.") from None
    return base + random.uniform(0.1, 0.5)


def validate_url(value, label):
    try:
        parts = urlsplit(value)
        valid = parts.scheme in {"http", "https"} and parts.hostname and parts.port != 0
    except ValueError:
        valid = False
    if not valid:
        raise StopJob(f"Set {label} to a complete HTTP(S) URL.")


def fetch_preview(target, proxy, *, attempts=3, max_wait=30.0,
                  wait_budget=60.0, sleep=time.sleep):
    validate_url(target, "TARGET_URL")
    validate_url(proxy, "PROXY_URL")
    if attempts < 1 or max_wait < 0 or wait_budget < 0:
        raise StopJob("Invalid retry limits.")
    waited = 0.0
    with requests.Session() as session:
        session.trust_env = False
        session.verify = os.environ.get("REQUESTS_CA_BUNDLE") or True
        session.mount("http://", HTTPAdapter(max_retries=0))
        session.mount("https://", HTTPAdapter(max_retries=0))
        proxies = {"http": proxy, "https": proxy}
        for attempt in range(1, attempts + 1):
            try:
                with session.get(target, proxies=proxies, timeout=(5, 15),
                                 allow_redirects=False, stream=True) as response:
                    status = response.status_code
                    if 200 <= status < 300:
                        chunk = next(response.iter_content(chunk_size=1024), b"")
                        return {"status": status, "attempts": attempt,
                                "preview_bytes": len(chunk)}
                    if status == 407:
                        raise StopJob("407: check proxy credentials or IP allowlist.")
                    if status == 403:
                        raise StopJob("403: review target access and request context.")
                    if status != 429:
                        raise StopJob(f"HTTP {status}: manual review required.")
                    if attempt == attempts:
                        raise StopJob("429: attempt limit reached; defer the job.")
                    delay = retry_delay(response.headers.get("Retry-After"), attempt)
                # The response is closed before waiting or issuing another request.
                if delay > max_wait or waited + delay > wait_budget:
                    raise StopJob("429: server wait exceeds local budget; defer the job.")
                sleep(delay)
                waited += delay
            except requests.exceptions.ProxyError:
                raise StopJob("Proxy connection or tunnel failed; inspect configuration.") from None
            except requests.exceptions.SSLError:
                raise StopJob("TLS verification failed; inspect certificates.") from None
            except requests.exceptions.Timeout:
                raise StopJob("Network timeout; inspect before rescheduling.") from None
            except (requests.exceptions.RequestException, OSError):
                raise StopJob("Transport failed; inspect without logging credentials.") from None
    raise StopJob("No result.")


def main():
    try:
        result = fetch_preview(os.environ.get("TARGET_URL", ""),
                               os.environ.get("PROXY_URL", ""))
        print(result)
        return 0
    except StopJob as error:
        print(f"Stopped: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
```

## Read the result as a transport check

A successful run might print:

```text
{'status': 200, 'attempts': 2, 'preview_bytes': 1024}
```

This is illustrative output. It means the script received a successful HTTP status and read a bounded preview. It does not establish that the page contains the right product, currency, market, or fresh data.

A real collector needs a separate content acceptance step. For price monitoring, that could require the expected product identifier, a recognizable currency, and a usable price field. Keep rejected content separate from network failures so a 200 response cannot silently count as a useful observation.

The same Session object preserves cookies during this run. A stable gateway URL does not guarantee a stable exit IP: the provider's rotation or sticky-session settings determine that behavior. Conversely, a Python Session does not configure a provider-side sticky session by itself.

## Where Gleam fits into this workflow

Gleam provides rotating residential proxy access with region selection and rotating or sticky session settings. Region selection helps align public price or search observations with the market you intend to measure. A sticky setting is useful when several related requests need a consistent session context; rotation can suit independent public-page observations that do not need that continuity.

Generated proxy endpoints give a collection script a concrete connection configuration to reuse. An IP allowlist offers an authorization option for workers with a stable outbound address. Traffic statistics help teams examine collection volume alongside accepted results, making it easier to notice when additional attempts are consuming traffic without producing useful data.

For this example, take the complete connection settings from Gleam's dashboard and use its documented HTTP(S) configuration if available for your endpoint. Apply location and session options there; the script does not invent gateway names or session parameters. Its benefit is predictable request handling once a valid endpoint has been supplied.

## Move repeated failures into scheduling

For a single worker, a small wait may be reasonable. Across many workers, independent retries can repeatedly hit the same limit at the same time.

A larger collector should coordinate work at the scope it controls: a target service, an account, or another documented quota boundary. After a long `Retry-After`, persist a next-eligible time in the queue and release the worker. This example only stops with a message; it does not implement persistence or automatic rescheduling.

Record task identifiers, status categories, attempts, and accepted results without storing proxy passwords or unnecessary response content. Use that record to adjust concurrency and collection frequency. Treat region and session as task requirements, rather than changing both whenever a request fails.

This pattern keeps the important decisions visible: which failures justify waiting, how much extra work is allowed, and when another component must take over.

## Verification and scope

The example passed 10 local automated test methods covering a simulated HTTP proxy, seconds and date forms of `Retry-After`, missing and invalid headers, attempt limits, individual and cumulative waiting limits, non-retried statuses, configuration errors, and sanitized transport failures. The proxy test confirmed that requests passed through the configured local endpoint.

These checks did not use a live Gleam endpoint. They did not validate real proxy authorization, HTTPS CONNECT, exit locations, sticky-session behavior, or production target responses. They verify the example's local control flow; confirm connection behavior with your own endpoint before incorporating it into a collection job.

The script is deliberately GET-only. Extending automatic retries to writes requires a separate review of operation semantics and idempotency.
