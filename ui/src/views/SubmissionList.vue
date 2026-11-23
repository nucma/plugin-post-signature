<script lang="ts" setup>
import { computed, onMounted, ref, watch } from "vue";
import {
  Dialog,
  IconRefreshLine,
  Toast,
  VButton,
  VEmpty,
  VEntity,
  VEntityContainer,
  VEntityField,
  VLoading,
  VPagination,
  VStatusDot,
} from "@halo-dev/components";
import {
  deleteSubmission,
  listSubmissions,
  updateSubmissionStatus,
} from "@/api/submissions";
import type { Submission } from "@/types/submission";
import SubmissionDetailModal from "./SubmissionDetailModal.vue";

const page = ref(1);
const size = ref(20);
const total = ref(0);
const items = ref<Submission[]>([]);
const loading = ref(false);
const statusFilter = ref<string | undefined>(undefined);

const detail = ref<Submission | undefined>(undefined);

const statusOptions = [
  { label: "全部状态", value: undefined },
  { label: "待处理", value: "PENDING" },
  { label: "已采纳", value: "APPROVED" },
  { label: "已处理", value: "DONE" },
  { label: "已驳回", value: "REJECTED" },
];

function formatDatetime(date?: string): string {
  if (!date) return "";
  const d = new Date(date);
  const p = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

function statusText(status?: string): string {
  return status === "DONE"
    ? "已处理"
    : status === "REJECTED"
      ? "已驳回"
      : status === "APPROVED"
        ? "已采纳"
        : status === "PENDING"
          ? "待处理"
          : status || "未知";
}

function statusState(status?: string): "success" | "warning" | "error" | "default" {
  return status === "DONE"
    ? "success"
    : status === "REJECTED"
      ? "error"
      : status === "APPROVED"
        ? "success"
        : status === "PENDING"
          ? "warning"
          : "default";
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

function sourceText(source?: string): string {
  return source === "email" ? "邮箱投稿" : "网站投稿";
}

async function fetchList() {
  loading.value = true;
  try {
    const data = await listSubmissions({ page: page.value, size: size.value });
    items.value = data.items || [];
    total.value = data.total || 0;
  } catch (error) {
    console.error("加载投稿列表失败", error);
    Toast.error("加载投稿列表失败，请稍后重试");
  } finally {
    loading.value = false;
  }
}

// 状态筛选：前端过滤（数据量通常不大，避免后端加查询参数）
const filteredItems = computed(() => {
  if (!statusFilter.value) return items.value;
  return items.value.filter((s) => s.spec.status === statusFilter.value);
});

watch([page, size], fetchList);
watch(statusFilter, () => {
  page.value = 1;
});

onMounted(fetchList);

async function markDone(submission: Submission) {
  try {
    await updateSubmissionStatus(
      submission.metadata.name,
      submission.spec.status === "DONE" ? "PENDING" : "DONE"
    );
    Toast.success(submission.spec.status === "DONE" ? "已恢复为待处理" : "已标记为已处理");
    await fetchList();
  } catch (error) {
    console.error("更新投稿状态失败", error);
    Toast.error("操作失败，请稍后重试");
  }
}

function removeSubmission(submission: Submission) {
  Dialog.warning({
    title: "删除这篇投稿？",
    description: `将删除「${submission.spec.title}」，此操作不可恢复。`,
    confirmType: "danger",
    onConfirm: async () => {
      try {
        await deleteSubmission(submission.metadata.name);
        Toast.success("删除成功");
        await fetchList();
      } catch (error) {
        console.error("删除投稿失败", error);
        Toast.error("删除失败，请稍后重试");
      }
    },
  });
}

function openDetail(submission: Submission) {
  detail.value = submission;
}

function closeDetail() {
  detail.value = undefined;
}
</script>

<template>
  <div>
    <div class=":uno: flex flex-col gap-3 border-b border-gray-100 bg-gray-50 px-4 py-3 md:flex-row md:items-center md:justify-between">
      <div class=":uno: flex items-center gap-2 text-sm text-gray-500">
        共 {{ total }} 篇投稿
      </div>
      <div class=":uno: flex items-center gap-2">
        <select
          v-model="statusFilter"
          class=":uno: rounded-md border border-gray-200 bg-white px-3 py-1.5 text-sm text-gray-700 outline-none"
        >
          <option v-for="opt in statusOptions" :key="String(opt.value)" :value="opt.value">
            {{ opt.label }}
          </option>
        </select>
        <VButton v-tooltip="'刷新'" aria-label="刷新投稿列表" size="sm" ghost @click="fetchList">
          <template #icon>
            <IconRefreshLine class=":uno: h-4 w-4" />
          </template>
        </VButton>
      </div>
    </div>

    <div v-if="loading" class=":uno: py-16">
      <VLoading />
    </div>

    <VEmpty
      v-else-if="!filteredItems.length"
      title="暂无投稿"
      message="访客通过「投稿文章」页面提交的内容会显示在这里"
    />

    <VEntityContainer v-else>
      <VEntity v-for="submission in filteredItems" :key="submission.metadata.name">
        <template #start>
          <VEntityField
            :title="submission.spec.title"
            :description="[submission.spec.author || '未填写署名', typeText(submission.spec.type), sourceText(submission.spec.source), submission.spec.postName ? '草稿 ' + submission.spec.postName.slice(0, 8) + '…' : null].filter(Boolean).join(' · ')"
            class=":uno: min-w-0 max-w-[32rem] cursor-pointer"
            @click="openDetail(submission)"
          />
        </template>

        <template #end>
          <VEntityField class=":uno: w-48 min-w-48">
            <template #description>
              <span class=":uno: block w-full truncate text-sm text-gray-500" :title="submission.spec.contact || '未填写联系方式'">
                {{ submission.spec.contact || "未填写联系方式" }}
              </span>
            </template>
          </VEntityField>
          <VEntityField class=":uno: w-32 min-w-32">
            <template #description>
              <span class=":uno: whitespace-nowrap text-sm text-gray-500 tabular-nums" :title="formatDatetime(submission.metadata.creationTimestamp)">
                {{ formatDatetime(submission.metadata.creationTimestamp) }}
              </span>
            </template>
          </VEntityField>
          <VEntityField class=":uno: w-24 min-w-24">
            <template #description>
              <VStatusDot :state="statusState(submission.spec.status)" :text="statusText(submission.spec.status)" />
            </template>
          </VEntityField>
          <VEntityField class=":uno: w-24 min-w-24">
            <template #description>
              <div class=":uno: flex justify-end gap-2">
                <VButton size="sm" type="secondary" @click="openDetail(submission)">
                  详情
                </VButton>
                <VButton
                  v-if="submission.spec.status === 'PENDING'"
                  size="sm"
                  type="primary"
                  @click="markDone(submission)"
                >
                  已处理
                </VButton>
                <VButton
                  v-else-if="submission.spec.status === 'DONE'"
                  size="sm"
                  type="secondary"
                  @click="markDone(submission)"
                >
                  恢复
                </VButton>
                <VButton
                  v-if="submission.spec.status === 'PENDING'"
                  size="sm"
                  type="danger"
                  ghost
                  @click="openDetail(submission)"
                >
                  驳回
                </VButton>
                <VButton size="sm" type="danger" ghost @click="removeSubmission(submission)">
                  删除
                </VButton>
              </div>
            </template>
          </VEntityField>
        </template>
      </VEntity>
    </VEntityContainer>

    <div v-if="total > 0" class=":uno: border-t border-gray-100 px-4 py-3">
      <VPagination
        v-model:page="page"
        v-model:size="size"
        :total="total"
        :size-options="[20, 30, 50, 100]"
      />
    </div>

    <!-- 投稿详情弹窗（独立组件，避免 VModal 初次挂载 visible=true 停在 display:none） -->
    <SubmissionDetailModal
      v-if="detail"
      :submission="detail"
      @close="closeDetail"
      @changed="fetchList"
    />
  </div>
</template>

<style scoped>
</style>
