export interface SubmissionSpec {
  title: string;
  content: string;
  contact?: string;
  author?: string;
  source?: string;
  status?: string;
  /** 投稿类型：article / idea / link / resource，缺省 article（兼容旧数据）。 */
  type?: string;
  /** 相关链接：link / resource 类型的推荐地址。 */
  url?: string;
  /** 采纳后生成的文章名（Post metadata.name）。 */
  postName?: string;
  ip?: string;
}

export interface Submission {
  apiVersion: string;
  kind: string;
  metadata: {
    name: string;
    creationTimestamp?: string;
    version?: number;
    labels?: Record<string, string>;
    annotations?: Record<string, string>;
  };
  spec: SubmissionSpec;
}

export interface SubmissionList {
  page: number;
  size: number;
  total: number;
  items: Submission[];
  first: boolean;
  last: boolean;
  hasNext: boolean;
  hasPrevious: boolean;
  totalPages: number;
}
