package run.halo.signature;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.Locale;

import org.springframework.web.reactive.function.server.ServerRequest;

/**
 * 客户端 IP 解析（限流 key 用）：本机/内网反代才读 X-Forwarded-For，
 * 且取转发链最右侧的合法 IP 字面量。
 *
 * <p>口径移植自 plugin-members 的 {@code RequestUtils}（四仓统一实现，勿各写各的）：
 * <ul>
 *   <li>直接对公网的请求（remoteAddress 非内网）一律用 socket 地址——XFF 最左值客户端可随意
 *       伪造，信它等于把限流关掉；最右值才是可信代理亲眼看到的对端地址。</li>
 *   <li>XFF 逐跳从右往左找第一个合法 IPv4/IPv6 字面量，只做字面量归一化，不做 DNS 解析
 *       （原实现曾对十六进制样的输入发起解析，把 Netty 事件循环拖死，见坑位档案）。</li>
 *   <li>X-Real-IP 作为 XFF 缺失时的兜底。</li>
 * </ul>
 *
 * <p>使用方：投稿限流（SubmissionPublicEndpoint）与全网划线限流（HighlightsEndpoint）。
 *
 * @since 0.0.6
 */
public final class ClientIpUtils {

    private ClientIpUtils() {
    }

    /** 从 ServerRequest 解析客户端 IP；解析不出时返回 {@code unknown}。 */
    public static String of(ServerRequest request) {
        InetSocketAddress peer = null;
        try {
            peer = connectionRemoteAddress(request.exchange().getRequest());
        } catch (Throwable ignored) {
            // 测试替身可能没有 exchange，回落到 ServerRequest 自带地址。
        }
        if (peer == null) {
            peer = request.remoteAddress().orElse(null);
        }
        return resolve(peer, request.headers()::firstHeader);
    }

    /**
     * Halo 2.27 的 forward-headers-strategy=native 会把 Spring remoteAddress 改写成 XFF
     * 最左值（客户端可伪造），所以信任边界必须取 Reactor Netty 的 TCP 层真实对端。
     */
    private static InetSocketAddress connectionRemoteAddress(
        org.springframework.http.server.reactive.ServerHttpRequest request) {
        Object nativeRequest = null;
        try {
            var method = request.getClass().getMethod("getNativeRequest");
            // Spring 7 的 ReactorServerHttpRequest 是 package-private 类；其 public 方法从
            // 插件包直接反射调用会抛 IllegalAccessException，必须放开访问才能拿到原生请求。
            method.setAccessible(true);
            nativeRequest = method.invoke(request);
        } catch (Throwable ignored) {
            // 测试替身可能没有原生请求访问器，回落到 Spring 包装后的地址。
        }
        if (nativeRequest instanceof reactor.netty.http.server.HttpServerRequest nettyRequest) {
            SocketAddress address = nettyRequest.connectionRemoteAddress();
            if (address instanceof InetSocketAddress inetSocketAddress
                && inetSocketAddress.getAddress() != null) {
                return inetSocketAddress;
            }
        }
        if (request instanceof reactor.netty.http.server.HttpServerRequest nettyRequest) {
            SocketAddress address = nettyRequest.connectionRemoteAddress();
            if (address instanceof InetSocketAddress inetSocketAddress
                && inetSocketAddress.getAddress() != null) {
                return inetSocketAddress;
            }
        }
        return request.getRemoteAddress();
    }

    static String resolve(InetSocketAddress remoteAddress,
        java.util.function.Function<String, String> firstHeader) {
        if (remoteAddress != null && remoteAddress.getAddress() != null) {
            // 只有来自本机/内网反向代理的请求才读取转发头，避免公网调用方伪造 IP。
            if (isTrustedProxy(remoteAddress)) {
                String forwarded = firstForwardedIp(firstHeader.apply("X-Forwarded-For"));
                if (forwarded != null) {
                    return forwarded;
                }
                String realIp = firstForwardedIp(firstHeader.apply("X-Real-IP"));
                if (realIp != null) {
                    return realIp;
                }
            }
            return remoteAddress.getAddress().getHostAddress();
        }
        return "unknown";
    }

    private static boolean isTrustedProxy(InetSocketAddress remoteAddress) {
        InetAddress address = remoteAddress.getAddress();
        return address.isAnyLocalAddress() || address.isLoopbackAddress()
            || address.isLinkLocalAddress() || address.isSiteLocalAddress()
            || isUniqueLocalIpv6(address);
    }

    private static boolean isUniqueLocalIpv6(InetAddress address) {
        byte[] bytes = address.getAddress();
        return bytes.length == 16 && (bytes[0] & 0xfe) == 0xfc;
    }

    /** 取转发链里最可信的一跳（从右往左第一个合法 IP 字面量）。 */
    private static String firstForwardedIp(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String[] hops = value.split(",");
        for (int i = hops.length - 1; i >= 0; i--) {
            String normalized = normalizeLiteral(hops[i].trim());
            if (normalized != null) {
                return normalized;
            }
        }
        return null;
    }

    /**
     * 只接受 IPv4/IPv6 字面量，返回规范化后的文本（仅用于限流 key，不发起网络查询）。
     *
     * @return 规范化地址；不是 IP 字面量时返回 {@code null}
     */
    private static String normalizeLiteral(String candidate) {
        if (candidate.isEmpty() || candidate.length() > 45) {
            return null;
        }
        String value = candidate;
        if (value.startsWith("[") && value.endsWith("]")) {
            value = value.substring(1, value.length() - 1);
        }
        if (value.indexOf(':') < 0) {
            return normalizeIpv4(value);
        }
        // IPv6：只保留十六进制与分隔符的结构，统一小写，避免同一地址多种写法被当成不同 key
        if (value.contains("%") || value.contains(":::")) {
            return null;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean allowed = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
                || (c >= 'A' && c <= 'F') || c == ':' || c == '.';
            if (!allowed) {
                return null;
            }
        }
        if (value.indexOf(':') < 2) {
            return null;
        }
        return value.toLowerCase(Locale.ROOT);
    }

    private static String normalizeIpv4(String value) {
        String[] parts = value.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        StringBuilder builder = new StringBuilder(15);
        for (int i = 0; i < parts.length; i++) {
            String part = parts[i];
            if (part.isEmpty() || part.length() > 3) {
                return null;
            }
            for (int j = 0; j < part.length(); j++) {
                if (part.charAt(j) < '0' || part.charAt(j) > '9') {
                    return null;
                }
            }
            int octet = Integer.parseInt(part);
            if (octet > 255) {
                return null;
            }
            if (i > 0) {
                builder.append('.');
            }
            builder.append(octet);
        }
        return builder.toString();
    }
}
