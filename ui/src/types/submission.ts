export interface SubmissionSpec {
  title: string;
  content: string;
  contact?: string;
  author?: string;
  source?: string;
  status?: string;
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
