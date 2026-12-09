import type { FaultRecord } from './faults.js';

export type GroundTruthQuery = (
  text: string,
  values: string[],
) => Promise<unknown>;

const INSERT_GROUND_TRUTH_SQL = `
  INSERT INTO public.ground_truth (
    ground_truth_id,
    service,
    fault_type,
    start_time,
    end_time
  )
  VALUES ($1, $2, $3, $4, $5)
  ON CONFLICT (ground_truth_id) DO NOTHING
`;

export async function persistGroundTruth(
  query: GroundTruthQuery,
  fault: FaultRecord,
): Promise<void> {
  await query(INSERT_GROUND_TRUTH_SQL, [
    fault.faultId,
    fault.service,
    fault.faultType,
    fault.startTime,
    fault.endTime,
  ]);
}
