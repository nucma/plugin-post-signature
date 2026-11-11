package run.halo.signature;

import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 仅在 MCP Server 插件在场时注册投稿 MCP 工具 Provider。
 *
 * <p>条件必须用类名字符串：MCP Server 未安装时本插件类路径没有该 API，
 * 普通类引用会直接 NoClassDefFoundError。MCP Server 不存在时投稿插件的
 * 其余功能（署名/划线/投稿）完全不受影响。</p>
 *
 * @since 0.0.6
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnClass(name = "run.halo.mcpserver.api.McpToolProvider")
public class SubmissionMcpConfiguration {

    @Bean
    SubmissionMcpToolProvider submissionMcpToolProvider(
        run.halo.app.core.user.service.RoleService roleService,
        run.halo.app.extension.ReactiveExtensionClient client,
        SubmissionAcceptService acceptService,
        SubmissionMailNotifier mailNotifier) {
        return new SubmissionMcpToolProvider(roleService, client, acceptService, mailNotifier);
    }
}
