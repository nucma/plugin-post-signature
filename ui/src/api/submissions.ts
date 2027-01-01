import { axiosInstance } from "@halo-dev/api-client";
import type { Submission, SubmissionList } from "@/types/submission";

const BASE_URL = "/apis/signature.plugin.halo.run/v1alpha1/submissions";
const VIEW_URL = "/apis/api.plugin.halo.run/v1alpha1/plugins/PluginPostSignature";

export interface SubmissionQuery {
  page: number;
  size: number;
  status?: string;
}

/**
 * 分页查询投稿脱敏视图；status 走服务端筛选，total 随之变化（HALO-091/101）。
 * 只读角色无标准 CRUD 读取权限，改走 submissions-view（不含 IP、注解与原始联系方式）。
 */
export async function listSubmissions(
  query: SubmissionQuery
): Promise<SubmissionList> {
  const params: Record<string, string | number> = {
    page: query.page, // Halo PageRequestImpl 页码从 1 开始
    size: query.size,
  };
  if (query.status) {
    params.status = query.status;
  }
  const { data } = await axiosInstance.get(`${VIEW_URL}/submissions-view`, { params });
  return data as SubmissionList;
}

export interface SubmissionConfigStatus {
  submitByWeb: boolean;
  submitByEmail: boolean;
  notifySubmitter: boolean;
  mailQuickReview: boolean;
  staffMailConfigured: boolean;
  configReadFailed: boolean;
}

/** 后台投稿配置状态，用于提示未配置收稿邮箱 / 设置读取失败（HALO-092/175）。 */
export async function getSubmissionStatus(): Promise<SubmissionConfigStatus> {
  const { data } = await axiosInstance.get(`${VIEW_URL}/submission-status`);
  return data as SubmissionConfigStatus;
}

/**
 * 更新投稿处理状态。
 *
 * <p>走后台动作端点而不是直接 PUT 扩展资源：标记已处理（DONE）时要给投稿人发
 * 「已收纳」通知，PUT 改字段不会触发任何服务端副作用，邮件就发不出去。
 * 恢复为待处理（PENDING）是撤销动作，不发通知。</p>
 */
export async function updateSubmissionStatus(
  name: string,
  status: string
): Promise<void> {
  const action = status === "DONE" ? "done" : "pending";
  await axiosInstance.post(
    `${BASE_URL}/${name}/${action}`,
    {},
    { headers: { "Content-Type": "application/json" } }
  );
}

/**
 * 删除一篇投稿。
 */
export async function deleteSubmission(name: string): Promise<void> {
  await axiosInstance.delete(`${BASE_URL}/${name}`);
}

/**
 * 驳回投稿并邮件通知投稿人。
 */
export async function rejectSubmission(
  name: string,
  reason: string
): Promise<Submission> {
  const { data } = await axiosInstance.post(
    `${BASE_URL}/${name}/reject`,
    { reason },
    { headers: { "Content-Type": "application/json" } }
  );
  return data as Submission;
}

/** 重发新投稿通知并签发新审核链接（HALO-168）。 */
export async function resendReviewMail(name: string): Promise<void> {
  await axiosInstance.post(
    `${BASE_URL}/${name}/resend-review`,
    {},
    { headers: { "Content-Type": "application/json" } }
  );
}

/**
 * 采纳投稿：生成文章草稿并回填关联（spec.postName），通知投稿人。
 */
export async function acceptSubmission(name: string): Promise<{
  name: string;
  postName: string;
  status: string;
}> {
  const { data } = await axiosInstance.post(
    `${BASE_URL}/${name}/accept`,
    {},
    { headers: { "Content-Type": "application/json" } }
  );
  return data;
}
