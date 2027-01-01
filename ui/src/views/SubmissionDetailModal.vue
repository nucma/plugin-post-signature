<script lang="ts" setup>
import { computed, ref } from "vue";
import { Dialog, Toast, VButton, VModal, VSpace } from "@halo-dev/components";
import { acceptSubmission, rejectSubmission, updateSubmissionStatus } from "@/api/submissions";
import type { Submission } from "@/types/submission";
import { useUiPermissions } from "@/composables/use-ui-permissions";

const props = defineProps<{
  submission: Submission;
  onClose: () => void;
  onChanged: () => void;
}>();

const { can, error: permissionsError, reload: reloadPermissions } = useUiPermissions();
const canManage = computed(() => can("plugin:signature:submission:manage"));

/** 推荐链接协议白名单（HALO-104）：只允许 http(s)，非 http(s) 一律不渲染成可点击链接。 */
const safeUrl = computed(() => {
  const raw = props.submission.spec.url;
  if (!raw) return "";
  try {
    const parsed = new URL(raw);
    return parsed.protocol === "http:" || parsed.protocol === "https:" ? raw : "";
  } catch {
    return "";
  }
});

/** 关联文章编辑地址：postName 必须编码后再拼（HALO-104）。 */
const postEditorUrl = computed(() => {
  const name = props.submission.spec.postName;
  return name ? `/console/posts/editor?name=${encodeURIComponent(name)}` : "";
});


const rejecting = ref(false);
const rejectReason = ref("");
const accepting = ref(false);

function close() {
  props.onClose();
}

function sourceText(source?: string): string {
  return source === "email" ? "邮箱投稿" : "网站投稿";
}

function typeText(type?: string): string {
  return type === "idea"
    ? "想法/选题"
    : type === "link"
      ? "链接推荐"
      : type === "resource"
        ? "资源推荐"
        : "文章";
}

function statusText(status?: string): string {
  return status === "DONE"
    ? "已处理"
    : status === "REJECTED"
      ? "已驳回"
      : status === "APPROVED"
        ? "已采纳"
        : status === "APPROVING"
          ? "采纳中"
          : status === "PENDING"
            ? "待处理"
            : status || "未知";
}

async function markDone() {
  try {
    await updateSubmissionStatus(
      props.submission.metadata.name,
      props.submission.spec.status === "DONE" ? "PENDING" : "DONE"
    );
    Toast.success(props.submission.spec.status === "DONE" ? "已恢复为待处理" : "已标记为已处理");
    props.onChanged();
    close();
  } catch (error) {
    console.error("更新投稿状态失败", error);
    Toast.error("操作失败，请稍后重试");
  }
}

function doAccept() {
  Dialog.info({
    title: "采纳这篇投稿？",
    description: "将按投稿内容生成一篇未发布的文章草稿（含署名与来源关联），并邮件通知投稿人。你可随时在「文章」里编辑或删除该草稿。",
    confirmType: "primary",
    onConfirm: async () => {
      accepting.value = true;
      try {
        const result = await acceptSubmission(props.submission.metadata.name);
        Toast.success(`已采纳，文章草稿已生成（${result.postName.slice(0, 8)}…）`);
        props.onChanged();
        close();
      } catch (error) {
        const message = (error as { response?: { data?: { detail?: string; message?: string } } })
          ?.response?.data;
        console.error("采纳投稿失败", error);
        Toast.error(message?.detail || message?.message || "采纳失败，请稍后重试");
      } finally {
        accepting.value = false;
      }
    },
  });
}

async function doReject() {
  const reason = rejectReason.value.trim();
  if (!reason) {
    Toast.warning("请填写驳回原因，将随邮件发送给投稿人");
    return;
  }
  rejecting.value = true;
  try {
    await rejectSubmission(props.submission.metadata.name, reason);
    Toast.success("已驳回，并已邮件通知投稿人");
    props.onChanged();
    close();
  } catch (error) {
    console.error("驳回投稿失败", error);
    Toast.error("驳回失败，请稍后重试");
  } finally {
    rejecting.value = false;
  }
}
</script>

<template>
  <VModal
    :title="submission.spec.title"
    :width="640"
    :mount-to-body="true"
    @close="close"
  >
    <div class="submission-detail">
      <div
        v-if="permissionsError"
        class=":uno: flex items-center justify-between gap-3 rounded-xl border border-amber-300 bg-amber-50 px-4 py-3 text-sm text-amber-800 dark:border-amber-700 dark:bg-amber-950/40 dark:text-amber-200"
      >
        <span>权限信息读取失败，管理操作按钮暂不可见</span>
        <VButton size="sm" type="secondary" @click="reloadPermissions">重试</VButton>
      </div>
      <div class="submission-detail__meta">
        <div class="submission-detail__meta-item">
          <span class="label">署名</span>
          <span>{{ submission.spec.author || "未填写" }}</span>
        </div>
        <div class="submission-detail__meta-item">
          <span class="label">联系邮箱</span>
          <span>{{ submission.spec.contact || "未填写" }}</span>
        </div>
        <div class="submission-detail__meta-item">
          <span class="label">来源</span>
          <span>{{ sourceText(submission.spec.source) }}</span>
        </div>
        <div class="submission-detail__meta-item">
          <span class="label">类型</span>
          <span>{{ typeText(submission.spec.type) }}</span>
        </div>
        <div class="submission-detail__meta-item">
          <span class="label">状态</span>
          <span>{{ statusText(submission.spec.status) }}</span>
        </div>
        <div v-if="submission.spec.url" class="submission-detail__meta-item">
          <span class="label">推荐链接</span>
          <a v-if="safeUrl" :href="safeUrl" target="_blank" rel="noopener noreferrer">{{ safeUrl }}</a>
          <span v-else>{{ submission.spec.url }}（非 http(s) 链接，已禁止点击）</span>
        </div>
        <div v-if="submission.spec.postName" class="submission-detail__meta-item">
          <span class="label">关联文章</span>
          <a :href="postEditorUrl" target="_self">{{ submission.spec.postName }}</a>
        </div>
      </div>
      <div class="submission-detail__content">{{ submission.spec.content }}</div>

      <div v-if="canManage && submission.spec.status === 'PENDING'" class="submission-detail__reject">
        <label class="submission-detail__reject-label" for="reject-reason">驳回原因（将发送给投稿人）</label>
        <textarea
          id="reject-reason"
          v-model="rejectReason"
          class="submission-detail__reject-input"
          rows="3"
          maxlength="500"
          placeholder="例如：题材与本平台定位不符，感谢投稿"
        />
      </div>
    </div>

    <template #footer>
      <VSpace>
        <VButton type="secondary" @click="close">关闭</VButton>
        <VButton
          v-if="canManage && submission.spec.status === 'PENDING'"
          type="primary"
          :loading="accepting"
          @click="doAccept"
        >
          采纳并生成草稿
        </VButton>
        <VButton
          v-if="canManage && submission.spec.status === 'PENDING'"
          type="danger"
          :loading="rejecting"
          @click="doReject"
        >
          驳回并通知
        </VButton>
        <VButton
          v-if="canManage && submission.spec.status !== 'PENDING'"
          :type="submission.spec.status === 'DONE' ? 'secondary' : 'default'"
          @click="markDone"
        >
          {{ submission.spec.status === "DONE" ? "恢复为待处理" : "标记已处理" }}
        </VButton>
      </VSpace>
    </template>
  </VModal>
</template>

<style scoped>
.submission-detail {
  display: flex;
  flex-direction: column;
  gap: 16px;
}
.submission-detail__meta {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 10px;
  padding: 12px;
  background: var(--halo-fill-color-quaternary, #f9fafb);
  border-radius: 8px;
}
:global(html.dark) .submission-detail__meta { background: #1f2937; }
.submission-detail__meta-item {
  display: flex;
  flex-direction: column;
  gap: 2px;
  font-size: 13px;
  color: var(--halo-text-color-primary, #374151);
  word-break: break-all;
}
:global(html.dark) .submission-detail__meta-item { color: #e5e7eb; }
.submission-detail__meta-item .label {
  font-size: 12px;
  color: var(--halo-text-color-secondary, #9ca3af);
}
:global(html.dark) .submission-detail__meta-item .label { color: #9ca3af; }
.submission-detail__content {
  padding: 12px;
  font-size: 14px;
  line-height: 1.8;
  color: var(--halo-text-color-primary, #1f2937);
  white-space: pre-wrap;
  word-break: break-word;
  border: 1px solid var(--halo-border-color, #e5e7eb);
  border-radius: 8px;
  max-height: 40vh;
  overflow-y: auto;
}
.submission-detail__reject {
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.submission-detail__reject-label {
  font-size: 13px;
  font-weight: 500;
  color: var(--halo-text-color-primary, #374151);
}
.submission-detail__reject-input {
  width: 100%;
  padding: 8px 10px;
  font-family: inherit;
  font-size: 14px;
  line-height: 1.6;
  color: var(--halo-text-color-primary, #111827);
  background: var(--halo-bg-color-base, #fff);
  border: 1px solid var(--halo-border-color, #d1d5db);
  border-radius: 6px;
  outline: none;
  resize: vertical;
  transition: border-color 0.15s ease, box-shadow 0.15s ease;
}
:global(html.dark) .submission-detail__content { border-color: #374151; color: #e5e7eb; }
:global(html.dark) .submission-detail__reject-label { color: #e5e7eb; }
:global(html.dark) .submission-detail__reject-input { background: #1f2937; color: #f3f4f6; border-color: #4b5563; }
.submission-detail__reject-input:focus {
  border-color: #dd3333;
  box-shadow: 0 0 0 2px rgba(221, 51, 51, 0.12);
}
</style>
