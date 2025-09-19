import pandas as pd
from typing import Dict

def run_checks(df: pd.DataFrame) -> Dict[str, int]:
    """Return simple data quality metrics and raise errors when checks fail.
    Customize this function with business rules.
    """
    checks = {}
    checks['row_count'] = len(df)
    checks['null_patient_ids'] = int(df['patient_id'].isnull().sum()) if 'patient_id' in df.columns else 0
    checks['negative_claims'] = int((df['claim_amount'] < 0).sum()) if 'claim_amount' in df.columns else 0

    # Example thresholds
    if checks['null_patient_ids'] > 0:
        raise AssertionError(f"null patient_id rows: {checks['null_patient_ids']}")
    if checks['negative_claims'] > 0:
        raise AssertionError(f"negative claim_amount rows: {checks['negative_claims']}")

    return checks

if __name__ == '__main__':
    # local quick test
    df = pd.DataFrame({'patient_id': [1,2,None], 'claim_amount': [100, -50, 20]})
    try:
        print(run_checks(df))
    except AssertionError as e:
        print('Check failed:', e)
