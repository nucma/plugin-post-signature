import { axiosInstance } from "@halo-dev/api-client";
import type { Submission, SubmissionList } from "@/types/submission";

const BASE_URL = "/apis/signature.plugin.halo.run/v1alpha1/submissions";

export interface SubmissionQuery {
  page: number;
  size: number;
  status?: string;
}

/**
 * 分页查询投稿列表；status 走服务端 fieldSelector 真筛选，total 随之变化（HALO-101）。
 */
export async function listSubmissions(
  query: SubmissionQuery
): Promise<SubmissionList> {
  const params: Record<string, string | number> = {
    page: query.page - 1, // Halo 分页从 0 开始
    size: query.size,
  };
  if (query.status) {
    params.fieldSelector = `spec.status=${query.status}`;
  }
  const { data } = await axiosInstance.get(BASE_URL, { params });
  return data as SubmissionList;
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
