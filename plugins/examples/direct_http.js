/**
 * Example Vortex JS Plugin: Direct HTTP Link Extractor
 *
 * Plugin Contract:
 *   - `PLUGIN_META`: static descriptor matching `vortex_core::PluginMetadata`
 *   - `resolve(url, context)`: returns a `vortex_core::PluginResult` object
 *
 * Available Sandboxed Host APIs:
 *   - `http_get(url, headers)` -> `{ status, headers, body }`
 *   - `http_post(url, body, headers)` -> `{ status, headers, body }`
 *   - `regex_extract(text, pattern)` -> `[fullMatch, group1, ...] | null`
 *   - `log(level, msg)`
 */

const PLUGIN_META = {
    id: "direct_http",
    name: "Direct HTTP Extractor",
    version: "0.1.0",
    supported_domains: ["direct.local", "example.com", "127.0.0.1"]
};

function resolve(url, context) {
    log("info", "Resolving URL via direct_http plugin: " + url);

    const headers = (context && context.headers) ? context.headers : {};
    const response = http_get(url, headers);

    if (response.status >= 400) {
        log("warn", "Upstream returned HTTP " + response.status + " for " + url);
        return {
            kind: "unavailable",
            data: {
                reason: "Upstream HTTP error: " + response.status
            }
        };
    }

    // Look for an anchor href pointing to an http/https resource.
    const linkMatch = regex_extract(
        response.body,
        '<a\\s+[^>]*href=["\'](https?://[^"\']+)["\']'
    );

    if (!linkMatch || !linkMatch[1]) {
        log("warn", "No direct download link found in page: " + url);
        return {
            kind: "unavailable",
            data: {
                reason: "No direct download link found on page"
            }
        };
    }

    const directUrl = linkMatch[1];
    const nameMatch = regex_extract(directUrl, '/([^/?#]+)(?:[?#].*)?$');
    const fileName = (nameMatch && nameMatch[1]) ? nameMatch[1] : null;

    log("info", "Extracted direct URL: " + directUrl);

    return {
        kind: "direct_download",
        data: {
            direct_url: directUrl,
            file_name: fileName,
            file_size: null,
            headers: {},
            checksum: null,
            resumable: true,
            max_connections: null
        }
    };
}
