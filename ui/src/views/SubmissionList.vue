<script lang="ts" setup>
import { onMounted, ref, watch } from "vue";
import {
  Dialog,
  IconArrowDown,
  IconRefreshLine,
  Toast,
  VButton,
  VDropdown,
  VDropdownItem,
  VEmpty,
  VLoading,
  VPagination,
  VPageHeader,
  VStatusDot,
} from "@halo-dev/components";
import {
  deleteSubmission,
  listSubmissions,
  updateSubmissionStatus,
} from "@/api/submissions";
import type { Submission } from "@/types/submission";
import { useUiPermissions } from "@/composables/use-ui-permissions";
import SubmissionDetailModal from "./SubmissionDetailModal.vue";

const { can } = useUiPermissions();
const canManage = () => can("plugin:signature:submission:manage");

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
  { label: "采纳中", value: "APPROVING" },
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
        : status === "APPROVING"
          ? "采纳中"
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
        : status === "APPROVING"
          ? "warning"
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
    // 状态筛选交给后端 fieldSelector，total 与列表口径一致，翻页不再跳变（HALO-101）
    const data = await listSubmissions({
      page: page.value,
      size: size.value,
      status: statusFilter.value,
    });
    items.value = data.items || [];
    total.value = data.total || 0;
  } catch (error) {
    console.error("加载投稿列表失败", error);
    Toast.error("加载投稿列表失败，请稍后重试");
  } finally {
    loading.value = false;
  }
}

watch([page, size, statusFilter], fetchList);
watch(statusFilter, () => {
  if (page.value !== 1) {
    page.value = 1;
  }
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
    <VPageHeader title="投稿管理">
      <template #icon>
        <IconRefreshLine class=":uno: h-5 w-5" />
      </template>
      <template #actions>
        <VButton v-tooltip="'刷新'" aria-label="刷新投稿列表" size="sm" type="secondary" @click="fetchList">
          <template #icon>
            <IconRefreshLine class=":uno: h-4 w-4" />
          </template>
          刷新
        </VButton>
      </template>
    </VPageHeader>

    <div class="gn-submissions :uno: space-y-4 p-4">
      <!-- 状态说明 + 筛选 -->
      <div class=":uno: flex flex-col gap-3 rounded-xl border border-gray-200 bg-white p-4 dark:border-gray-700 dark:bg-gray-800 md:flex-row md:items-center md:justify-between">
        <div class=":uno: flex items-center gap-2 text-sm text-gray-600 dark:text-gray-300">
          共 {{ total }} 篇投稿
        </div>
        <div class=":uno: flex items-center gap-2">
          <VDropdown placement="bottom-end" :distance="6">
            <button
              type="button"
              class=":uno: inline-flex h-8 w-32 cursor-pointer items-center justify-between gap-2 rounded-lg border border-gray-200 bg-white px-2.5 text-sm text-gray-700 transition-colors dark:border-gray-600 dark:bg-gray-700 dark:text-gray-200"
            >
              <span class=":uno: truncate">{{ statusOptions.find((o) => o.value === statusFilter)?.label || "全部状态" }}</span>
              <IconArrowDown class=":uno: h-3.5 w-3.5 shrink-0 text-gray-400" />
            </button>
            <template #popper>
              <VDropdownItem
                v-for="opt in statusOptions"
                :key="String(opt.value)"
                :selected="statusFilter === opt.value"
                @click="statusFilter = opt.value"
              >
                <span class=":uno: whitespace-nowrap">{{ opt.label }}</span>
              </VDropdownItem>
            </template>
          </VDropdown>
        </div>
      </div>

      <VLoading v-if="loading" class=":uno: py-16" />

      <VEmpty
        v-else-if="!items.length"
        title="暂无投稿"
        message="访客通过「投稿文章」页面提交的内容会显示在这里"
      />

      <!-- 连续表格：随宿主亮暗模式切换 -->
      <div v-else class="gn-table :uno: overflow-hidden rounded-xl border border-gray-200 bg-white dark:border-gray-700 dark:bg-gray-800">
        <!-- 表头 -->
        <div class="gn-table-head :uno: grid items-center gap-3 border-b border-gray-200 bg-gray-50 px-4 py-2.5 text-xs font-semibold text-gray-500 dark:border-gray-700 dark:bg-gray-900/40 dark:text-gray-400" style="grid-template-columns:minmax(0,2.2fr) minmax(0,1.4fr) minmax(0,1.1fr) 88px 150px">
          <span>投稿内容</span>
          <span>联系方式</span>
          <span>提交时间</span>
          <span>状态</span>
          <span class=":uno: text-right">操作</span>
        </div>
        <!-- 行 -->
        <div
          v-for="submission in items"
          :key="submission.metadata.name"
          class="gn-table-row :uno: grid items-center gap-3 px-4 py-3"
          style="grid-template-columns:minmax(0,2.2fr) minmax(0,1.4fr) minmax(0,1.1fr) 88px 150px"
        >
          <div class=":uno: min-w-0 cursor-pointer" @click="openDetail(submission)">
            <div class=":uno: truncate text-sm font-semibold text-gray-800 dark:text-gray-100">{{ submission.spec.title }}</div>
            <div class=":uno: mt-1 truncate text-xs text-gray-500 dark:text-gray-400">
              {{ [submission.spec.author || '未填写署名', typeText(submission.spec.type), sourceText(submission.spec.source), submission.spec.postName ? '草稿 ' + submission.spec.postName.slice(0, 8) + '…' : null].filter(Boolean).join(' · ') }}
            </div>
          </div>
          <div class=":uno: truncate text-sm text-gray-600 dark:text-gray-300">{{ submission.spec.contact || '未填写联系方式' }}</div>
          <div class=":uno: whitespace-nowrap text-sm tabular-nums text-gray-500 dark:text-gray-400">
            {{ formatDatetime(submission.metadata.creationTimestamp) }}
          </div>
          <div>
            <VStatusDot :state="statusState(submission.spec.status)" :text="statusText(submission.spec.status)" />
          </div>
          <div class=":uno: flex items-center justify-end gap-1.5">
            <VButton size="sm" type="secondary" @click="openDetail(submission)">详情</VButton>
            <VDropdown v-if="canManage()" placement="bottom-end" :distance="6">
              <button
                type="button"
                class=":uno: inline-flex h-8 w-8 cursor-pointer items-center justify-center rounded-md border border-gray-200 bg-white text-gray-500 transition-colors hover:bg-gray-50 dark:border-gray-600 dark:bg-gray-700 dark:text-gray-300 dark:hover:bg-gray-600"
                aria-label="更多操作"
              >
                <IconArrowDown class=":uno: h-3.5 w-3.5" />
              </button>
              <template #popper>
                <VDropdownItem v-if="submission.spec.status === 'PENDING'" @click="markDone(submission)">
                  <span class=":uno: whitespace-nowrap">标记已处理</span>
                </VDropdownItem>
                <VDropdownItem v-else-if="submission.spec.status === 'DONE'" @click="markDone(submission)">
                  <span class=":uno: whitespace-nowrap">恢复为待处理</span>
                </VDropdownItem>
                <VDropdownItem v-if="submission.spec.status === 'PENDING'" @click="openDetail(submission)">
                  <span class=":uno: whitespace-nowrap">驳回</span>
                </VDropdownItem>
                <VDropdownItem @click="removeSubmission(submission)">
                  <span class=":uno: whitespace-nowrap text-red-600">删除</span>
                </VDropdownItem>
              </template>
            </VDropdown>
          </div>
        </div>
      </div>

      <div v-if="total > 0" class=":uno: rounded-xl border border-gray-200 bg-white px-4 py-3 dark:border-gray-700 dark:bg-gray-800">
        <VPagination
          v-model:page="page"
          v-model:size="size"
          :total="total"
          :size-options="[20, 30, 50, 100]"
        />
      </div>
    </div>

    <SubmissionDetailModal
      v-if="detail"
      :submission="detail"
      @close="closeDetail"
      @changed="fetchList"
    />
  </div>
</template>

<style scoped>
/* 投稿管理：行分隔与悬浮高亮随宿主亮暗模式变化 */
.gn-table-row {
  border-top: 1px solid var(--color-border, #e5e7eb);
  transition: background .15s ease;
}
.gn-table-row:hover { background: rgba(127, 127, 127, 0.06); }
:global(html.dark) .gn-table-row { border-top-color: #374151; }
</style>
