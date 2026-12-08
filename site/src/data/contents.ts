// The site's table of contents, shown in the header's Contents menu. The panel flows the groups into three
// columns, so keep them in an order that fills the columns evenly. The modules and concept lessons come from
// their own data files; add a standalone page here when you add it to src/pages/.
import { conceptLessons } from "./concepts";
import { personas } from "./personas";

export interface ContentsLink {
  label: string;
  // Path under the site's base, as href() takes it: "" for the home page, "concepts/" for a section.
  to: string;
  note?: string;
}

export const contents: { title: string; links: ContentsLink[] }[] = [
  {
    title: "Modules",
    links: [
      { label: "Monitoring a data pipeline", to: "", note: "The order flow and all modules" },
      ...personas.map((p) => ({ label: p.name, to: `personas/${p.slug}/`, note: p.role })),
    ],
  },
  {
    title: "Concepts",
    links: [
      { label: "All concepts and the glossary", to: "concepts/" },
      ...conceptLessons.map((l) => ({ label: l.title, to: `concepts/${l.slug}/` })),
    ],
  },
  {
    title: "Scenarios",
    links: [
      { label: "A cross-team incident", to: "scenario/" },
      { label: "A resource limit", to: "resource-limit/" },
    ],
  },
  {
    title: "Guides",
    links: [{ label: "Coalesce lineage", to: "coalesce/", note: "Lineage for Coalesce jobs that Airflow starts" }],
  },
  {
    title: "Reference",
    links: [
      { label: "Config", to: "config/", note: "What each product needs in this demo" },
      { label: "Datadog products", to: "tools/" },
    ],
  },
];
