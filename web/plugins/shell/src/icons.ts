import {
  ArrowDownUp,
  Bot,
  Boxes,
  ChartColumn,
  Circle,
  Cloud,
  Code,
  GitBranch,
  LayoutDashboard,
  LayoutGrid,
  LayoutList,
  type LucideIcon,
  Network,
  Plug,
  Puzzle,
  Route,
  ScrollText,
  Search,
  Settings,
  Shapes,
  Shield,
  ShieldCheck,
  SquareTerminal,
  Table2,
  UserRound,
  Users,
  Waypoints,
} from 'lucide-react';

/** Icon names a `shell.nav.section` entry may use (plugins pass a name, never a component). */
const ICONS: Record<string, LucideIcon> = {
  overview: LayoutDashboard,
  data: Table2,
  query: Code,
  search: Search,
  pages: LayoutList,
  streams: Waypoints,
  connectors: Plug,
  graph: Network,
  git: GitBranch,
  pipelines: Route,
  cloud: Cloud,
  settings: Settings,
  approvals: ShieldCheck,
  namespaces: Boxes,
  canvas: Shapes,
  chart: ChartColumn,
  plugin: Puzzle,
  // The org's pages (API2 Task 10), as the original console drew them.
  projects: LayoutGrid,
  teams: Users,
  members: UserRound,
  audit: ScrollText,
  agents: Bot,
  access: Shield,
  studio: SquareTerminal,
  // Loams Desktop's Transfers page (design 85).
  transfers: ArrowDownUp,
};

export const ICON_NAMES = Object.keys(ICONS);

export function iconFor(name: string | undefined): LucideIcon {
  return (name && ICONS[name]) || Circle;
}
