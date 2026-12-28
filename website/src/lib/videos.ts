import beginnerSelfTest from '#lib/self-tests/beginner.json';
import dataAnalystSelfTest from '#lib/self-tests/data-analyst.json';
import dataEngineerSelfTest from '#lib/self-tests/data-engineer.json';

/** Each video has one level. Learn lists videos easiest level first. */
export const levels = ['Beginner', 'Intermediate', 'Advanced'] as const;

/** Who a video is for. A security analyst uses the data downstream and looks at pipelines to see how a record
 * became what arrived; a data analyst edits pipelines; a data engineer connects sources and destinations; an
 * administrator runs smeltr. */
export const roles = [
  'Security analyst',
  'Data analyst',
  'Data engineer',
  'Administrator',
] as const;

export const topics = [
  'Access',
  'AI agent',
  'Demo',
  'Deploy',
  'Destinations',
  'Docker',
  'Exceptions',
  'Git',
  'HTTPS',
  'Install',
  'Kubernetes',
  'Lookups',
  'Parsing',
  'Pipelines',
  'Review',
  'Schemas',
  'Status',
  'Transform',
  'Workers',
] as const;

/** A training video. One with no `youtube` id is not out yet: its course lists it as coming soon. */
export type Video = {
  title: string;
  /** The video's page is /learn/{course}/{slug}. */
  slug: string;
  youtube?: string;
  minutes?: number;
  poster?: string;
  level: (typeof levels)[number];
  roles: (typeof roles)[number][];
  topics: (typeof topics)[number][];
  /** A long video's chapters, in order, as YouTube marks them: each starts `start` seconds in. The titles come first,
   * for the self-test; the starts come with the video. */
  chapters?: Chapter[];
};

export type Chapter = { title: string; start?: number };

/** A question with four choices, one of them right. `chapter` is where the course teaches it, counted from 1 in the
 * course's `parts`; `answer` is the course's own answer, shown once the visitor picks. */
export type Question = {
  chapter: number;
  question: string;
  choices: string[];
  right: number;
  answer: string;
};

/** Questions a visitor answers after the course. The page scores them in the browser and keeps nothing. */
export type SelfTest = { questions: Question[] };

/** Videos watched in order: a full course, or else a tutorial. The course's page is /learn/{slug}, and its self-test
 * /learn/{slug}/self-test. */
export type Course = {
  title: string;
  slug: string;
  /** The demo has what the course shows, so the course links to it. */
  demo?: true;
  /** A full course, taken from start to end with a self-test after it. Learn lists full courses under Courses, even
   * before they are out, and the rest under Tutorials. */
  full?: true;
  selfTest?: SelfTest;
  /** A course with `about` has an overview page at /learn/{slug}, and its video plays at /learn/{slug}/{video}. */
  about?: About;
  videos: Video[];
};

/** What a course sets out to do, what a viewer needs to follow along, and the courses that follow it. */
export type About = { goal: string; needs: string[]; next?: string[] };

/** The video the home page shows. */
export const walkthrough: Video = {
  title: 'Fixing a feed in smeltr',
  slug: 'fixing-a-feed',
  level: 'Beginner',
  roles: ['Security analyst', 'Data analyst'],
  topics: ['Demo', 'Exceptions', 'Parsing', 'Pipelines'],
  youtube: 't_6-JqXfFtM',
  minutes: 6,
  poster: '/videos/walkthrough-poster.jpg',
};

/** What each role's course has so far: a role with none is coming soon. */
const roleCourse: { [R in (typeof roles)[number]]?: Pick<Course, 'selfTest' | 'videos'> } = {
  'Data analyst': {
    selfTest: dataAnalystSelfTest,
    videos: [
      {
        title: 'Smeltr Data Analyst',
        slug: 'smeltr-data-analyst',
        youtube: 'ZMBvzqbgDg4',
        minutes: 59,
        poster: '/videos/smeltr-data-analyst-poster.jpg',
        chapters: [
          { title: 'Where a pipeline runs', start: 0 },
          { title: 'Records, fields and types', start: 305 },
          { title: 'Parse two formats', start: 728 },
          { title: 'Code steps in depth', start: 1067 },
          { title: 'Smeltr code as a language', start: 1347 },
          { title: 'Test as you build', start: 1600 },
          { title: 'Normalize to one schema', start: 1944 },
          { title: 'Enrich', start: 2484 },
          { title: 'Reduce the noise', start: 2945 },
          { title: 'Route and share', start: 3336 },
        ],
        level: 'Intermediate',
        roles: ['Data analyst'],
        topics: [
          'Workers',
          'Parsing',
          'Transform',
          'Pipelines',
          'Schemas',
          'Lookups',
          'Exceptions',
        ],
      },
    ],
  },
  'Data engineer': {
    selfTest: dataEngineerSelfTest,
    videos: [
      {
        title: 'Smeltr Data Engineer',
        slug: 'smeltr-data-engineer',
        youtube: '66u0jDa_aAM',
        minutes: 72,
        poster: '/videos/smeltr-data-engineer-poster.jpg',
        chapters: [
          { title: 'Delivery guarantees', start: 0 },
          { title: 'Collect from the network', start: 501 },
          { title: 'Collect from storage and databases', start: 946 },
          { title: 'Put Kafka in the middle', start: 1362 },
          { title: 'Data contracts', start: 1785 },
          { title: 'Deliver to search and databases', start: 2050 },
          { title: 'Archive files', start: 2462 },
          { title: 'Observe a feed', start: 2798 },
          { title: 'When a destination fails', start: 3178 },
          { title: 'Scale a feed', start: 3584 },
        ],
        level: 'Intermediate',
        roles: ['Data engineer'],
        topics: ['Destinations', 'Exceptions', 'Pipelines', 'Schemas', 'Status', 'Workers'],
      },
    ],
  },
};

/** The full courses that follow Beginner, one for each role. */
const roleCourses: Course[] = roles.map((role) => ({
  title: role,
  slug: role.toLowerCase().replaceAll(' ', '-'),
  full: true,
  videos: [],
  ...roleCourse[role],
}));

const allCourses: Course[] = [
  {
    title: 'Beginner',
    slug: 'beginner',
    full: true,
    selfTest: beginnerSelfTest,
    about: {
      goal: 'Install smeltr, bring in one real feed, shape it, deliver it, and fix it when it breaks.',
      needs: [
        'Two Linux machines with Docker: one for the leader, one for a second worker',
        'A Linux server whose rsyslog can forward its auth log, with an account that signs in over SSH with a password',
        'Elasticsearch, with an API key that may add documents to one index',
      ],
      next: roleCourses.map((c) => c.slug),
    },
    videos: [
      {
        title: 'Smeltr Beginner',
        slug: 'smeltr-beginner',
        youtube: 'fEbfrwcGzhE',
        minutes: 53,
        poster: '/videos/smeltr-beginner-poster.jpg',
        chapters: [
          { title: 'How smeltr works', start: 0 },
          { title: 'Install and enroll', start: 325 },
          { title: 'Bring in a syslog feed', start: 740 },
          { title: 'Shape the records', start: 1402 },
          { title: 'Deliver and deploy', start: 1991 },
          { title: 'Watch it run', start: 2424 },
          { title: 'When it breaks', start: 2691 },
        ],
        level: 'Beginner',
        roles: ['Security analyst', 'Data analyst', 'Data engineer', 'Administrator'],
        topics: [
          'Install',
          'Docker',
          'Workers',
          'Pipelines',
          'Parsing',
          'Deploy',
          'Status',
          'Exceptions',
        ],
      },
    ],
  },
  ...roleCourses,
  {
    title: 'Demo walkthrough',
    slug: 'demo-walkthrough',
    demo: true,
    videos: [walkthrough],
  },
  {
    title: 'Getting started',
    slug: 'getting-started',
    videos: [
      {
        title: 'Install smeltr',
        slug: 'install',
        level: 'Beginner',
        roles: ['Administrator'],
        topics: ['Docker', 'Install'],
        youtube: '5h2pd3w98IA',
        minutes: 2,
        poster: '/videos/getting-started-1-poster.jpg',
      },
      {
        title: 'Enroll a worker',
        slug: 'enroll-a-worker',
        level: 'Beginner',
        roles: ['Administrator'],
        topics: ['Docker', 'Install', 'Workers'],
        youtube: 'rQ2lwZWkN4U',
        minutes: 2,
        poster: '/videos/getting-started-2-poster.jpg',
      },
      {
        title: 'Build your first pipeline',
        slug: 'first-pipeline',
        level: 'Beginner',
        roles: ['Data analyst', 'Data engineer'],
        topics: ['Pipelines'],
        youtube: 'bGxqdr5B06E',
        minutes: 4,
        poster: '/videos/getting-started-3-poster.jpg',
      },
      {
        title: 'Review and deploy a change',
        slug: 'review-and-deploy',
        level: 'Beginner',
        roles: ['Data analyst', 'Data engineer'],
        topics: ['Deploy', 'Review'],
        youtube: 'MAtSWX5Hznc',
        minutes: 2,
        poster: '/videos/getting-started-4-poster.jpg',
      },
    ],
  },
  {
    title: 'Data engineering with the smeltr agent',
    slug: 'agent',
    videos: [
      {
        title: 'Set Up Your AI Data Engineer in smeltr',
        slug: 'setup',
        level: 'Beginner',
        roles: ['Administrator'],
        topics: ['AI agent'],
        youtube: 'DiXMyUMlLWw',
        minutes: 3,
        poster: '/videos/agent-course-1-poster.jpg',
      },
      {
        title: 'AI Agent Builds a FortiGate to Elasticsearch Pipeline',
        slug: 'build-a-pipeline',
        level: 'Beginner',
        roles: ['Data analyst', 'Data engineer'],
        topics: ['AI agent', 'Parsing', 'Pipelines'],
        youtube: 'QqPgbVsE2I0',
        minutes: 3,
        poster: '/videos/agent-course-2-poster.jpg',
      },
      {
        title: 'Review and Deploy What Your AI Agent Built',
        slug: 'review-and-deploy',
        level: 'Beginner',
        roles: ['Data analyst', 'Data engineer'],
        topics: ['AI agent', 'Deploy', 'Review'],
        youtube: 'P8AqcVGqBxo',
        minutes: 5,
        poster: '/videos/agent-course-3-poster.jpg',
      },
      {
        title: 'Ask Your AI Agent About Your Fleet',
        slug: 'ask-about-your-fleet',
        level: 'Beginner',
        roles: ['Data engineer'],
        topics: ['AI agent', 'Status'],
        youtube: '48eIRNY_K50',
        minutes: 2,
        poster: '/videos/agent-course-4-poster.jpg',
      },
      {
        title: 'Have Your AI Agent Fix a Pipeline Problem',
        slug: 'fix-a-problem',
        level: 'Intermediate',
        roles: ['Data analyst', 'Data engineer'],
        topics: ['AI agent', 'Exceptions'],
        youtube: 'yXhaDPrdRc4',
        minutes: 3,
        poster: '/videos/agent-course-5-poster.jpg',
      },
    ],
  },
  {
    title: 'Trusted HTTPS',
    slug: 'trusted-https',
    videos: [
      {
        title: "Trust your leader's certificate",
        slug: 'trust-your-leaders-certificate',
        level: 'Beginner',
        roles: ['Administrator'],
        topics: ['HTTPS'],
        youtube: 'wX9O5T6-VNk',
        minutes: 2,
        poster: '/videos/trusted-https-1-poster.jpg',
      },
      {
        title: 'Order a certificate over ACME',
        slug: 'order-a-certificate-over-acme',
        level: 'Advanced',
        roles: ['Administrator'],
        topics: ['HTTPS'],
        youtube: 'J48N4nNLh0Y',
        minutes: 3,
        poster: '/videos/trusted-https-2-poster.jpg',
      },
      {
        title: 'Put a reverse proxy in front',
        slug: 'put-a-reverse-proxy-in-front',
        level: 'Advanced',
        roles: ['Administrator'],
        topics: ['HTTPS'],
        youtube: '6KF244WjVeU',
        minutes: 2,
        poster: '/videos/trusted-https-3-poster.jpg',
      },
    ],
  },
  {
    title: 'Shape your data',
    slug: 'shape-your-data',
    videos: [
      {
        title: 'Parse raw text',
        slug: 'parse-raw-text',
        level: 'Intermediate',
        roles: ['Security analyst', 'Data analyst'],
        topics: ['Parsing', 'Pipelines'],
        youtube: 'jFOLnXjTI00',
        minutes: 3,
        poster: '/videos/shape-your-data-1-poster.jpg',
      },
      {
        title: 'Transform with steps and code',
        slug: 'transform-with-steps-and-code',
        level: 'Intermediate',
        roles: ['Security analyst', 'Data analyst'],
        topics: ['Pipelines', 'Transform'],
        youtube: 'pMNWXEH30BA',
        minutes: 2,
        poster: '/videos/shape-your-data-2-poster.jpg',
      },
      {
        title: 'Enrich with lookups',
        slug: 'enrich-with-lookups',
        level: 'Intermediate',
        roles: ['Security analyst', 'Data analyst'],
        topics: ['Lookups', 'Pipelines'],
        youtube: '0XVgPvPXBV4',
        minutes: 3,
        poster: '/videos/shape-your-data-3-poster.jpg',
      },
      {
        title: 'Hold to a schema',
        slug: 'hold-to-a-schema',
        level: 'Advanced',
        roles: ['Security analyst', 'Data analyst'],
        topics: ['Pipelines', 'Schemas'],
        youtube: 'gRZAyKU5O1k',
        minutes: 3,
        poster: '/videos/shape-your-data-4-poster.jpg',
      },
    ],
  },
  {
    title: 'Work as a team',
    slug: 'work-as-a-team',
    videos: [
      {
        title: 'Give a teammate access',
        slug: 'give-a-teammate-access',
        level: 'Beginner',
        roles: ['Administrator'],
        topics: ['Access'],
        youtube: 'gwTY2LbT-pI',
        minutes: 2,
        poster: '/videos/work-as-a-team-1-poster.jpg',
      },
      {
        title: "Review a teammate's change",
        slug: 'review-a-teammates-change',
        level: 'Intermediate',
        roles: ['Data analyst'],
        topics: ['Access', 'Deploy', 'Review'],
        youtube: '5WFBNojgMaw',
        minutes: 4,
        poster: '/videos/work-as-a-team-2-poster.jpg',
      },
      {
        title: 'Follow a GitHub repository',
        slug: 'follow-a-github-repository',
        level: 'Advanced',
        roles: ['Administrator'],
        topics: ['Git'],
        youtube: 'h1WlIMw--cE',
        minutes: 3,
        poster: '/videos/work-as-a-team-3-poster.jpg',
      },
      {
        title: 'Approve from smeltr',
        slug: 'approve-from-smeltr',
        level: 'Advanced',
        roles: ['Administrator'],
        topics: ['Git', 'Review'],
        youtube: 'K5VT47ZBGNk',
        minutes: 2,
        poster: '/videos/work-as-a-team-4-poster.jpg',
      },
    ],
  },
  {
    title: 'Install on Kubernetes',
    slug: 'install-on-kubernetes',
    videos: [
      {
        title: 'Run the leader on Kubernetes',
        slug: 'run-the-leader-on-kubernetes',
        level: 'Advanced',
        roles: ['Administrator'],
        topics: ['HTTPS', 'Install', 'Kubernetes'],
        youtube: 'xqdWcGobXxw',
        minutes: 4,
        poster: '/videos/install-on-kubernetes-1-poster.jpg',
      },
      {
        title: 'Add workers that keep their identity',
        slug: 'add-workers-that-keep-their-identity',
        level: 'Advanced',
        roles: ['Administrator'],
        topics: ['Install', 'Kubernetes', 'Workers'],
        youtube: 'INKxB7IaPQo',
        minutes: 3,
        poster: '/videos/install-on-kubernetes-2-poster.jpg',
      },
      {
        title: 'Autoscale workers',
        slug: 'autoscale-workers',
        level: 'Advanced',
        roles: ['Administrator'],
        topics: ['Kubernetes', 'Workers'],
        youtube: '724W0fyyIdI',
        minutes: 3,
        poster: '/videos/install-on-kubernetes-3-poster.jpg',
      },
    ],
  },
  {
    title: 'Handle exceptions',
    slug: 'handle-exceptions',
    videos: [
      {
        title: 'Where bad records go',
        slug: 'where-bad-records-go',
        level: 'Intermediate',
        roles: ['Security analyst', 'Data analyst'],
        topics: ['Exceptions', 'Parsing'],
        youtube: 'UsoSUz6zyXE',
        minutes: 2,
        poster: '/videos/handle-exceptions-1-poster.jpg',
      },
      {
        title: 'When a source blocks',
        slug: 'when-a-source-blocks',
        level: 'Intermediate',
        roles: ['Data analyst', 'Data engineer', 'Administrator'],
        topics: ['Exceptions', 'Status'],
        youtube: '-EQPcOsrfDg',
        minutes: 3,
        poster: '/videos/handle-exceptions-2-poster.jpg',
      },
      {
        title: 'Route exceptions to a topic',
        slug: 'route-exceptions-to-a-topic',
        level: 'Intermediate',
        roles: ['Data analyst', 'Data engineer'],
        topics: ['Deploy', 'Exceptions'],
        youtube: 'eKbDQS7Wvrw',
        minutes: 2,
        poster: '/videos/handle-exceptions-3-poster.jpg',
      },
    ],
  },
  {
    title: 'Deliver to your stack',
    slug: 'deliver-to-your-stack',
    videos: [
      {
        title: 'Send records to Elasticsearch',
        slug: 'send-records-to-elasticsearch',
        level: 'Intermediate',
        roles: ['Data engineer'],
        topics: ['Deploy', 'Destinations'],
        youtube: 'CP8AfWkL_-I',
        minutes: 3,
        poster: '/videos/deliver-to-your-stack-1-poster.jpg',
      },
      {
        title: 'Archive to S3 as Parquet',
        slug: 'archive-to-s3-as-parquet',
        level: 'Intermediate',
        roles: ['Data engineer'],
        topics: ['Destinations'],
        youtube: 'faaXpX05j4A',
        minutes: 3,
        poster: '/videos/deliver-to-your-stack-2-poster.jpg',
      },
      {
        title: 'Send logs over OpenTelemetry',
        slug: 'send-logs-over-opentelemetry',
        level: 'Intermediate',
        roles: ['Data engineer'],
        topics: ['Destinations', 'Pipelines'],
        youtube: 'MTL0wH_gWh4',
        minutes: 4,
        poster: '/videos/deliver-to-your-stack-3-poster.jpg',
      },
      {
        title: 'When a destination fails',
        slug: 'when-a-destination-fails',
        level: 'Intermediate',
        roles: ['Data engineer', 'Data analyst'],
        topics: ['Destinations', 'Exceptions', 'Pipelines'],
        youtube: 'YnymXR8uRHQ',
        minutes: 4,
        poster: '/videos/deliver-to-your-stack-4-poster.jpg',
      },
    ],
  },
  {
    title: 'Run a fleet',
    slug: 'run-a-fleet',
    videos: [
      {
        title: "Find what's wrong",
        slug: 'find-whats-wrong',
        level: 'Intermediate',
        roles: ['Administrator'],
        topics: ['Status'],
        youtube: 'L5rKaKg7THI',
        minutes: 3,
        poster: '/videos/run-a-fleet-1-poster.jpg',
      },
      {
        title: 'Send logs and metrics to your platform',
        slug: 'send-logs-and-metrics',
        level: 'Intermediate',
        roles: ['Administrator'],
        topics: ['Destinations', 'Status'],
        youtube: 'G5VqczHaNKE',
        minutes: 4,
        poster: '/videos/run-a-fleet-2-poster.jpg',
      },
      {
        title: 'Get alerted',
        slug: 'get-alerted',
        level: 'Intermediate',
        roles: ['Administrator'],
        topics: ['Status'],
        youtube: '2Ig5T9TYRUk',
        minutes: 2,
        poster: '/videos/run-a-fleet-3-poster.jpg',
      },
      {
        title: 'Size a worker',
        slug: 'size-a-worker',
        level: 'Intermediate',
        roles: ['Administrator'],
        topics: ['Docker', 'Workers'],
        youtube: 'uXoPwL8mwT8',
        minutes: 2,
        poster: '/videos/run-a-fleet-4-poster.jpg',
      },
      {
        title: 'Back up and restore the leader',
        slug: 'back-up-and-restore',
        level: 'Intermediate',
        roles: ['Administrator'],
        topics: ['Docker'],
        youtube: 'aRa2UvsAGuQ',
        minutes: 2,
        poster: '/videos/run-a-fleet-5-poster.jpg',
      },
      {
        title: 'Upgrade smeltr',
        slug: 'upgrade-smeltr',
        level: 'Intermediate',
        roles: ['Administrator'],
        topics: ['Docker', 'Install', 'Workers'],
        youtube: 'cn0Aax63y0M',
        minutes: 2,
        poster: '/videos/run-a-fleet-6-poster.jpg',
      },
    ],
  },
  {
    title: 'Organize your pipelines',
    slug: 'organize-your-pipelines',
    videos: [
      {
        title: 'Split records between routes',
        slug: 'split-records-between-routes',
        level: 'Intermediate',
        roles: ['Data analyst'],
        topics: ['Pipelines'],
        youtube: '8AHLeeck82E',
        minutes: 3,
        poster: '/videos/organize-your-pipelines-1-poster.jpg',
      },
      {
        title: 'Choose destinations by what a record holds',
        slug: 'choose-destinations',
        level: 'Intermediate',
        roles: ['Data analyst'],
        topics: ['Destinations', 'Pipelines'],
        youtube: 'l2R7eLqC4uA',
        minutes: 2,
        poster: '/videos/organize-your-pipelines-2-poster.jpg',
      },
      {
        title: 'Share steps with a Call step',
        slug: 'share-steps-with-a-call-step',
        level: 'Intermediate',
        roles: ['Data analyst'],
        topics: ['Pipelines', 'Transform'],
        youtube: 'HcSGGiW-caA',
        minutes: 2,
        poster: '/videos/organize-your-pipelines-3-poster.jpg',
      },
      {
        title: 'Run pipelines on a worker group',
        slug: 'run-pipelines-on-a-worker-group',
        level: 'Intermediate',
        roles: ['Administrator', 'Data engineer'],
        topics: ['Deploy', 'Pipelines', 'Workers'],
        youtube: '9iJCzTxhWUA',
        minutes: 3,
        poster: '/videos/organize-your-pipelines-4-poster.jpg',
      },
      {
        title: 'Move a pipeline to another leader',
        slug: 'move-a-pipeline',
        level: 'Intermediate',
        roles: ['Data engineer'],
        topics: ['Git', 'Pipelines', 'Review'],
        youtube: '3WoDAjF5TAQ',
        minutes: 2,
        poster: '/videos/organize-your-pipelines-5-poster.jpg',
      },
    ],
  },
  {
    title: 'Read a pipeline',
    slug: 'read-a-pipeline',
    videos: [
      {
        title: 'Find the pipeline behind your data',
        slug: 'find-the-pipeline-behind-your-data',
        level: 'Beginner',
        roles: ['Security analyst'],
        topics: ['Pipelines', 'Status'],
        youtube: 'LFWBgVFSc20',
        minutes: 2,
        poster: '/videos/read-a-pipeline-1-poster.jpg',
      },
      {
        title: 'Follow a record through a pipeline',
        slug: 'follow-a-record',
        level: 'Beginner',
        roles: ['Security analyst'],
        topics: ['Pipelines'],
        youtube: '7G9Q3kRrEfQ',
        minutes: 2,
        poster: '/videos/read-a-pipeline-2-poster.jpg',
      },
      {
        title: 'Find which step changed a field',
        slug: 'find-which-step-changed-a-field',
        level: 'Beginner',
        roles: ['Security analyst'],
        topics: ['Pipelines', 'Transform'],
        youtube: 'GG0XTG9IzIM',
        minutes: 1,
        poster: '/videos/read-a-pipeline-3-poster.jpg',
      },
      {
        title: 'Find the original of a record that arrived',
        slug: 'find-the-original-of-a-record',
        level: 'Beginner',
        roles: ['Security analyst'],
        topics: ['Destinations', 'Pipelines'],
        youtube: '50J3WMqyfkc',
        minutes: 2,
        poster: '/videos/read-a-pipeline-4-poster.jpg',
      },
      {
        title: 'Find why a record did not arrive',
        slug: 'find-why-a-record-did-not-arrive',
        level: 'Beginner',
        roles: ['Security analyst'],
        topics: ['Destinations', 'Pipelines'],
        youtube: 'aCNXXb2S7Vc',
        minutes: 2,
        poster: '/videos/read-a-pipeline-5-poster.jpg',
      },
    ],
  },
  {
    title: 'Write smeltr code',
    slug: 'write-smeltr-code',
    videos: [
      {
        title: 'Give values a type',
        slug: 'give-values-a-type',
        level: 'Advanced',
        roles: ['Data analyst'],
        topics: ['Transform'],
        youtube: '_KMVTPeAGkc',
        minutes: 3,
        poster: '/videos/write-smeltr-code-1-poster.jpg',
      },
      {
        title: 'Handle missing values',
        slug: 'handle-missing-values',
        level: 'Advanced',
        roles: ['Data analyst'],
        topics: ['Transform'],
        youtube: 'g50OOF-s0pU',
        minutes: 2,
        poster: '/videos/write-smeltr-code-2-poster.jpg',
      },
      {
        title: 'Catch bad data with try',
        slug: 'catch-bad-data-with-try',
        level: 'Advanced',
        roles: ['Data analyst'],
        topics: ['Exceptions', 'Transform'],
        youtube: 'l4hZH9sYgfs',
        minutes: 2,
        poster: '/videos/write-smeltr-code-3-poster.jpg',
      },
      {
        title: 'Work with arrays',
        slug: 'work-with-arrays',
        level: 'Advanced',
        roles: ['Data analyst'],
        topics: ['Transform'],
        youtube: 'SAKv54Z4vwY',
        minutes: 2,
        poster: '/videos/write-smeltr-code-4-poster.jpg',
      },
      {
        title: 'Turn array items into records',
        slug: 'turn-array-items-into-records',
        level: 'Advanced',
        roles: ['Data analyst'],
        topics: ['Transform'],
        youtube: 'XxmsLC_rd1I',
        minutes: 3,
        poster: '/videos/write-smeltr-code-5-poster.jpg',
      },
    ],
  },
];

export const released = (course: Course) => course.videos.filter((v) => v.youtube);

/** The courses the site shows: those with a video out. */
export const courses = allCourses.filter((c) => released(c).length);

/** The full courses, in order, whether or not they are out. */
export const fullCourses = allCourses.filter((c) => c.full);

/** The courses with a self-test. Its page is out before its course's video, so the video can show the page's
 * address. */
export const selfTested = allCourses.filter((c) => c.selfTest);

/** What a course is watched in: a long video's chapters, or else the course's videos. A self-test's questions name
 * their chapter by its place here. `href` plays the part, once it is out. */
export function parts(course: Course): { title: string; href?: string }[] {
  const [first] = course.videos;
  if (course.videos.length === 1 && first.chapters) {
    const watch = first.youtube ? `/learn/${course.slug}/${first.slug}` : undefined;
    return first.chapters.map((c) => ({
      title: c.title,
      href: watch && c.start !== undefined ? `${watch}#t=${c.start}` : undefined,
    }));
  }
  return course.videos.map((v) => ({
    title: v.title,
    href: v.youtube ? `/learn/${course.slug}/${v.slug}` : undefined,
  }));
}

/** How many videos (or a long video's chapters) the course has and how long the released ones run, as its cards say it. */
export function courseLength(course: Course): string {
  const out = released(course);
  const soon = course.videos.length - out.length;
  const minutes = out.reduce((sum, v) => sum + (v.minutes ?? 0), 0);
  const chapters = out.length === 1 && out[0].chapters?.length;
  const videos = chapters
    ? `${chapters} chapters`
    : out.length === 1
      ? '1 video'
      : `${out.length} videos`;
  return `${videos}${soon ? `, ${soon} coming soon` : ''} · ${minutes} min`;
}
