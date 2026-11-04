<script setup lang="ts">
import { onMounted, ref } from "vue";
import { Toast, VButton, VModal, VSpace } from "@halo-dev/components";
import { coreApiClient } from "@halo-dev/api-client";
import type { ListedPost } from "@halo-dev/api-client";

const BYLINE_KEY = "nucma.cn/author";

const props = defineProps<{
  post: ListedPost;
  onClose: () => void;
}>();

const visible = ref(false);
const saving = ref(false);
const name = ref(props.post.post.metadata.annotations?.[BYLINE_KEY] ?? "");

// Halo 的 VModal 只在 visible 由 false 变 true 时才播放进入动画，
// 初次挂载直接给 true 会一直停在 display:none，因此延后一帧再打开。
onMounted(() => {
  requestAnimationFrame(() => {
    visible.value = true;
  });
});

function close() {
  visible.value = false;
  props.onClose();
}

async function submit() {
  const postName = props.post.post.metadata.name as string;
  const value = name.value.trim();
  saving.value = true;

  try {
    const { data } = await coreApiClient.content.post.getPost({ name: postName });
    const annotations = { ...(data.metadata.annotations ?? {}) };

    if (value) {
      annotations[BYLINE_KEY] = value;
    } else {
      delete annotations[BYLINE_KEY];
    }

    await coreApiClient.content.post.updatePost({
      name: postName,
      post: {
        ...data,
        metadata: {
          ...data.metadata,
          annotations,
        },
      },
    });

    if (value) {
      Toast.success(`这篇的署名已改为「${value}」`);
    } else {
      Toast.success("已清除自定义署名，回到主题默认署名");
    }

    close();
  } catch (error) {
    console.error("设置署名失败", error);
    Toast.error("保存失败，请稍后重试");
  } finally {
    saving.value = false;
  }
}
</script>

<template>
  <VModal
    :visible="visible"
    title="设置署名"
    :width="480"
    :mount-to-body="true"
    @close="close"
  >
    <div class="byline-dialog">
      <p class="byline-dialog__post">{{ props.post.post.spec.title }}</p>

      <label class="byline-dialog__label" for="byline-input">署名文字</label>
      <input
        id="byline-input"
        v-model="name"
        class="byline-dialog__input"
        type="text"
        maxlength="40"
        placeholder="例如：联盟编辑部 / 校园观察员"
        @keyup.enter="submit"
      />

      <p class="byline-dialog__hint">
        只对这一篇生效，会显示在文章页、首页卡片、归档卡片和搜索结果里。留空则回到主题设置里的默认署名。
      </p>
    </div>

    <template #footer>
      <VSpace>
        <VButton type="secondary" @click="close">取消</VButton>
        <VButton type="primary" :loading="saving" @click="submit">保存</VButton>
      </VSpace>
    </template>
  </VModal>
</template>

<style scoped>
.byline-dialog {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.byline-dialog__post {
  margin: 0 0 4px;
  font-size: 13px;
  color: #6b7280;
  line-height: 1.6;
  word-break: break-all;
}

.byline-dialog__label {
  font-size: 13px;
  font-weight: 500;
  color: #374151;
}

.byline-dialog__input {
  width: 100%;
  padding: 8px 10px;
  font-size: 14px;
  color: #111827;
  background: #fff;
  border: 1px solid #d1d5db;
  border-radius: 6px;
  outline: none;
  transition: border-color 0.15s ease, box-shadow 0.15s ease;
}

.byline-dialog__input:focus {
  border-color: #dd3333;
  box-shadow: 0 0 0 2px rgba(221, 51, 51, 0.12);
}

.byline-dialog__hint {
  margin: 4px 0 0;
  font-size: 12px;
  line-height: 1.7;
  color: #9ca3af;
}
</style>
