# Pixel Tracker Research Notes

## Version 2 findings (December 2026)

These replace the version 1 notes below where they disagree.

- **Version 1 read Gmail backwards.** `GoogleImageProxy` marks a displayed message, not a prefetch. The prefetcher uses `Chrome/42.0.2311.135 Safari/537.36 Edge/12.246 Mozilla/5.0` with the referer `http://mail.google.com/`, which version 1 counted as a human. Gmail prefetched about 62% of the messages in the study.
- **Outlook** prefetches from Microsoft's network with headless Chrome. On outlook.com a real open comes straight from the reader's browser.
- **Proton** uses identical headers for prefetch and open. Fonts and SVG load only during prefetch and would tell them apart, but the design does not count on them surviving Gmail's compose window. Early Proton requests are therefore reported as undeterminable.
- **Layers add coverage, not certainty.** On Proton for Android a plain `<img>` gave no open signal while `<picture>` and paragraph backgrounds did.
- **Apple Mail Privacy Protection** downloads content when a message arrives. No layer can recover the open.
- **Unsettled:** sources disagree on whether Gmail refetches an uncached image on later opens, so the open count is a minimum.

Sources: [Chand et al., USENIX Security 2025](https://www.usenix.org/system/files/usenixsecurity25-chand.pdf) (headers, tables 2, 5-8 and 12), [Bird on Gmail prefetching](https://bird.com/blog/gmail-prefetching-images), [Apple](https://support.apple.com/guide/mail/mlhlp1205/mac), [Word to the Wise](https://wordtothewise.com/2021/09/apple-mpp/) (Apple's user agent, 2021 beta).

## Live Gmail test, 28 December 2026

One message between two Gmail accounts, with the pixel inserted by hand from its URL (without the extension).

- Opening it triggered `GoogleImageProxy` from Google's network (AS15169), with no referer, 54 seconds after sending.
- The same request also arrived twice **while composing**, before sending. Requests before delivery are now ignored.
- Reopening it 12 minutes later triggered new requests: three within 20 seconds, counted as one more open (2 in total). Gmail did not serve only its cached copy.
- No prefetch was seen. One message is too few to conclude anything from that.
- Gmail's message id matched the send time within two seconds, and the thread id matched when writing began. The extension relies on both.

Still untested: the extension inside real Gmail, the extension inside Safari, and the filter for the sender's own views.

## Could fonts, cookies or JavaScript make it more reliable?

Reviewed in December 2026 from published sources, not from tests of our own.

| Technique | Verdict | Why |
|---|---|---|
| JavaScript in the email | No | Email clients do not run it |
| Cookies on the pixel | No | Gmail, Yahoo and Apple fetch through proxies, so no cookie reaches the reader |
| Remote fonts | No for Gmail | Gmail removes `@font-face`; elsewhere a font only shows that something rendered |
| `:hover` images | Rarely | Needs a `<style>` block and a mouse over the right spot |
| Two mutually exclusive media queries | Promising, narrow | A renderer loads one image, a blind preloader loads both. Needs a `<style>` block, which Gmail's compose window is not expected to keep |
| AMP for Email | No | Each sender must register and own a website on its domain |
| CSS fingerprinting | Rejected | It identifies devices and people, which is not the goal, and does not prove reading |
| Working around Apple's protection or blocked images | Rejected | The recipient chose not to send this signal; "cannot tell" is the honest answer |
| Native read receipts | Complementary | Google offers them to work or school accounts only, and the recipient can see or decline the request |
| Tracked link to a page | Strongest after a reply | JavaScript and cookies work there, so a visible page and a real interaction can be told from a scanner |

Proton is less certain than the version 2 rules assume: the NDSS study says its server fetches every remote resource on receipt, while the USENIX study saw separate requests on open.

Sources: [Trampert et al., NDSS 2025](https://www.ndss-symposium.org/wp-content/uploads/2025-s238-paper.pdf), [Gmail CSS support](https://developers.google.com/workspace/gmail/design/css), [AMP sender registration](https://developers.google.com/workspace/gmail/ampemail/register), [Can I email](https://www.caniemail.com/features/css-at-font-face/).

# Version 1 notes

## Current reality
- Gmail still fetches remote images through its own proxy, so image requests still happen, but the fetch metadata belongs to Google and not to the human browser session.
- Apple Mail Privacy Protection still preloads remote content in the background, so image opens cannot be trusted as a human-open signal in that client family.
- CSS `background-image` remains a useful secondary beacon because support is broad enough across modern email clients to provide another signal path beyond a naked 1x1 `<img>`.
- `@font-face` remains niche in email clients, so it should be treated as experimental diagnostic telemetry and never as the primary open signal.

## Multilayer strategy
1. Use a signed primary image beacon with a non-suspicious `2x1` asset path, not a raw `1x1` query-string pixel.
2. Add a CSS `background-image` beacon on a tiny low-opacity element for clients that still resolve CSS remote assets.
3. Add a dark-mode CSS beacon so WebKit-like renderers can expose an extra signal when the dark-mode media query evaluates.
4. Add a tiny remote font beacon as diagnostic-only telemetry. It helps identify clients that resolve font assets, but it must not count as a real open by itself.
5. Classify events server-side into `human_browser`, `gmail_proxy`, `prefetch_proxy`, `font_loader`, or `unknown_proxy`.
6. Surface confidence and layer in Telegram instead of collapsing every hit into a binary “opened / not opened”.

## Real tests run in this repo
- Local Cloudflare Worker dev server via `wrangler dev`.
- Independent webhook capture server via `python3 scripts/pixel_smoke_test.py capture`.
- Gmail-proxy simulation with `curl -A 'GoogleImageProxy' -H 'X-Gmail-Fetch-Info: msgid=probe'`.
- Real Chromium render via `playwright screenshot` against a standalone HTML fixture generated by `python3 scripts/pixel_smoke_test.py bundle`.

## Sources
- Apple Support: [Protect email privacy in Mail on Mac](https://support.apple.com/en-tj/guide/mail/mlhlp1205/mac)
- Email on Acid: [Dark Mode Pixel Hack How-To](https://media.emailonacid.com/wp-content/uploads/2021/01/Dark-Mode-Pixel-Hack-HowTo.pdf)
- Can I Email: [CSS gradients / background-image support notes](https://www.caniemail.com/features/css-linear-gradient/)
- Open Email Standards: [Font guidance and support caveats](https://www.docs.openstandards.email/)
