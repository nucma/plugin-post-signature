package run.halo.signature;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetSocketAddress;

import org.junit.jupiter.api.Test;

class ClientIpUtilsTest {

    @Test
    void ignoresForwardedHeadersWhenTcpPeerIsPublicEvenIfHaloRemappedRemoteAddress() {
        assertThat(ClientIpUtils.resolve(
            new InetSocketAddress("198.51.100.10", 8080),
            name -> "127.0.0.1, 203.0.113.8")).isEqualTo("198.51.100.10");
    }

    @Test
    void acceptsForwardedHeadersWhenTcpPeerIsLocalProxy() {
        assertThat(ClientIpUtils.resolve(
            new InetSocketAddress("127.0.0.1", 8080),
            name -> "198.51.100.7, 203.0.113.8")).isEqualTo("203.0.113.8");
    }
}
