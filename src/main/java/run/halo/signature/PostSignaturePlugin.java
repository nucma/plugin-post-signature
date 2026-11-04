package run.halo.signature;

import org.springframework.stereotype.Component;

import run.halo.app.plugin.BasePlugin;
import run.halo.app.plugin.PluginContext;

/**
 * 文章署名插件。
 *
 * <p>只提供控制台扩展：在文章列表的操作菜单里加「设置署名」，
 * 把填写的文字写进该文章的元数据 nucma.cn/author。主题侧读取这个键，
 * 因此每篇文章可以有各自的署名，且不需要绑定注册用户。
 *
 * @since 0.0.1
 */
@Component
public class PostSignaturePlugin extends BasePlugin {

    public PostSignaturePlugin(PluginContext pluginContext) {
        super(pluginContext);
    }
}
