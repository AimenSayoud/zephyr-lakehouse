import { PROJECT } from '@/config/project';
import { ShowcasePage } from '@/components/ShowcasePage';
import { LakehouseWorkbench } from '@/components/LakehouseWorkbench';

export default function Page() {
  return <ShowcasePage project={PROJECT} workbench={<LakehouseWorkbench />} />;
}
