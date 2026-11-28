// "Quét nguồn" — the source catalog crawl schedule. The pipeline wizard picks
// tables and reads their columns, keys and statistics from that cache, so a
// source is crawled before its first pipeline and then on this schedule.
//
// URL: /settings?tab=jobs (older links with `&sub=…` still land here).
import CatalogScheduleSubTab from './CatalogScheduleSubTab';

export default function JobsManagementTab() {
  return <CatalogScheduleSubTab />;
}
