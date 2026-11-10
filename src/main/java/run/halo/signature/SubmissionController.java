package run.halo.signature;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.server.ServerWebExchange;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import run.halo.app.theme.TemplateNameResolver;
import run.halo.app.theme.router.ModelConst;

/**
 * 投稿前台控制器：把 {@code /submit} 路由到主题的 {@code submit.html} 模板。
 *
 * <p>页面本身（在线表单 + 邮箱投稿卡片）由主题提供；这里只负责把请求交给主题渲染，
 * 与 {@code /members}、{@code /links} 由各自插件注册路由的做法一致。</p>
 *
 * @since 0.0.3
 */
@Slf4j
@Controller
@RequestMapping("/submit")
@RequiredArgsConstructor
public class SubmissionController {

    static final String TEMPLATE_NAME = "submit";
    static final String TEMPLATE_ID_VALUE = "plugin:PluginPostSignature:submit";

    private final TemplateNameResolver templateNameResolver;
    private final SubmissionMailNotifier mailNotifier;

    @GetMapping
    public Mono<String> submit(Model model, ServerWebExchange exchange) {
        model.addAttribute("pluginName", "PluginPostSignature");
        // 收稿邮箱走后台设置（settings.yaml 可配），读取失败回退默认值。
        return mailNotifier.receiveEmail()
            .defaultIfEmpty(SubmissionMailNotifier.DEFAULT_RECEIVE_EMAIL)
            .map(email -> {
                model.addAttribute("submitEmail", email);
                model.addAttribute(ModelConst.TEMPLATE_ID, TEMPLATE_ID_VALUE);
                return templateNameResolver.resolveTemplateNameOrDefault(exchange,
                    TEMPLATE_NAME);
            })
            .flatMap(mono -> mono);
    }
}
