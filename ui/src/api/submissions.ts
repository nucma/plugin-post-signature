import { axiosInstance } from "@halo-dev/api-client";
import type { Submission, SubmissionList } from "@/types/submission";

const BASE_URL = "/apis/signature.plugin.halo.run/v1alpha1/submissions";

export interface SubmissionQuery {
  page: number;
  size: number;
}

/**
 * 分页查询投稿列表（全部状态）。
 */
export async function listSubmissions(
  query: SubmissionQuery
): Promise<SubmissionList> {
  const { data } = await axiosInstance.get(BASE_URL, {
    params: {
      page: query.page - 1, // Halo 分页从 0 开始
      size: query.size,
    },
  });
  return data as SubmissionList;
}

/**
 * 更新投稿状态（PENDING / DONE）。返回最新 version 交给调用方刷新。
 */
export async function updateSubmissionStatus(
  name: string,
  submission: Submission,
  status: string
): Promise<Submission> {
  const { data } = await axiosInstance.put(
    `${BASE_URL}/${name}`,
    {
      ...submission,
      spec: {
        ...submission.spec,
        status,
      },
    },
    { headers: { "Content-Type": "application/json" } }
  );
  return data as Submission;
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
