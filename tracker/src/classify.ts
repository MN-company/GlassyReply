/**
 * What a single asset request tells us about who made it.
 *
 * - proxy_open:      a webmail proxy that fetches when the message is displayed
 * - direct:          a mail client or browser fetching without a proxy
 * - automated:       prefetchers and security scanners
 * - preload_proxy:   Apple Mail Privacy Protection, which fetches whether or not anyone reads
 * - ambiguous_proxy: Proton's proxy, whose headers are identical for prefetch and open
 */
export type Kind = "proxy_open" | "direct" | "automated" | "preload_proxy" | "ambiguous_proxy" | "unknown";

export interface RequestTraits {
  userAgent: string;
  referer: string;
  fetchDest: string;
  purpose: string;
  asn: number | null;
}

const MICROSOFT_ASN = 8075;

export function classify({ userAgent, referer, fetchDest, purpose, asn }: RequestTraits): Kind {
  const ua = userAgent.trim();

  if (/GoogleImageProxy|YahooMailProxy/i.test(ua)) return "proxy_open";

  // Gmail's prefetcher: a frozen Edge 12 string and an http:// (not https://) referer.
  if (/Chrome\/42\.0\.2311\.135 .*Edge\/12\.246/.test(ua) || referer.startsWith("http://mail.google.com")) {
    return "automated";
  }
  if (/HeadlessChrome|GoogleOther|Gmail-content-sampling|\bbot\b|crawler|spider/i.test(ua)) return "automated";
  if (/prefetch/i.test(purpose)) return "automated";
  // Outlook's scanners load the pixel as a page; a displayed message loads it as an image.
  if (/^(iframe|object|embed|document)$/.test(fetchDest)) return "automated";

  if (ua === "Mozilla/5.0") return "preload_proxy";

  const looksLikeClient = /Chrome\/|Firefox\/|Safari\/|AppleWebKit\/|Edg\/|Outlook|Thunderbird|MSOffice/.test(ua);
  if (looksLikeClient && asn === MICROSOFT_ASN) return "automated";
  if (/X11; Linux x86_64.*Chrome\//.test(ua) && !referer) return "ambiguous_proxy";
  return looksLikeClient ? "direct" : "unknown";
}
