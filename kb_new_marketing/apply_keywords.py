"""
구파일(마케팅신업종룰)의 키워드 브랜칭 패턴을
신파일(카테고리매핑_취합본_수정) 시트에 적용하는 스크립트.

작업 순서:
  1. 구파일에서 키워드가 있는 28행 추출 및 브랜칭 패턴 분석
  2. 신파일에서 해당 행 찾아 키워드 적용 (브랜칭은 행 분리)
  3. 키워드 적용된 신파일 저장
  4. rule_converter로 변환
  5. 구파일 변환본과 키워드 비교 검증
"""

import sys
from pathlib import Path

import pandas as pd
import numpy as np

BASE_DIR = Path('/Users/whatssub/PycharmProjects/psj/mart_v2/kb_new_marketing')

OLD_FILE = BASE_DIR / '[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑로직 20260122.xlsx'
NEW_FILE = BASE_DIR / '[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260213(최종본).xlsx'
OUTPUT_FILE = BASE_DIR / '카테고리매핑_취합본_키워드적용.xlsx'
CONVERTED_FILE = BASE_DIR / '카테고리매핑_취합본_키워드적용_converted.xlsx'


def format_keyword_filter(inc_kw: str | None, exc_kw: str | None) -> str | None:
    """포함/제외 키워드를 신파일의 '키워드 필터링' 컬럼 형식으로 변환.

    포함 키워드 -> 줄바꿈 구분 그대로
    제외 키워드 -> '키워드1,키워드2 외' 형식
    """
    if inc_kw and not pd.isna(inc_kw):
        # 포함 키워드: 줄바꿈 구분 그대로
        return str(inc_kw).strip()
    elif exc_kw and not pd.isna(exc_kw):
        # 제외 키워드: 줄바꿈 -> 쉼표, 끝에 ' 외' 추가
        keywords = [k.strip() for k in str(exc_kw).strip().split('\n') if k.strip()]
        return ','.join(keywords) + ' 외'
    return None


def step1_extract_keyword_patterns(df_old: pd.DataFrame) -> dict:
    """구파일에서 키워드 브랜칭 패턴 추출.

    Returns:
        {
            'branching': {kb_value: [list of row dicts with inc/exc keywords]},
            'solo': {kb_value: row dict with inc/exc keywords},
            'all_kw_rows': DataFrame of all keyword rows
        }
    """
    has_kw = df_old['포함 키워드'].notna() | df_old['제외 키워드'].notna()
    kw_rows = df_old[has_kw].copy()

    print(f'=== 1단계: 구파일 키워드 패턴 추출 ===')
    print(f'총 행수: {len(df_old)}, 키워드 있는 행: {len(kw_rows)}')

    # Group by KB + WS
    kw_rows['ws_key'] = kw_rows['왓섭_카테고리 분류(최대 5단계)'].fillna('')
    kw_rows['kb_key'] = kw_rows['KB_마케팅신업종'].fillna('')

    groups = kw_rows.groupby(['kb_key', 'ws_key'])

    branching = {}
    solo = {}

    for (kb, ws), g in groups:
        rows_data = []
        for _, row in g.iterrows():
            rows_data.append({
                'rule_id': row['룰ID'],
                'kb': kb,
                'ws_old': ws,
                'inc_kw': row['포함 키워드'] if pd.notna(row['포함 키워드']) else None,
                'exc_kw': row['제외 키워드'] if pd.notna(row['제외 키워드']) else None,
                'code': row['구업종 룰'] if pd.notna(row['구업종 룰']) else None,
            })

        if len(g) >= 2:
            branching[(kb, ws)] = rows_data
        else:
            solo[(kb, ws)] = rows_data[0]

    print(f'브랜칭 패턴 (2행 이상): {len(branching)}개 조합')
    for (kb, ws), rows in sorted(branching.items()):
        print(f'  KB: {kb} | WS: {ws} ({len(rows)}행)')
    print(f'단독 키워드 행: {len(solo)}개')

    return {
        'branching': branching,
        'solo': solo,
        'all_kw_rows': kw_rows,
    }


def step2_apply_keywords(df_new: pd.DataFrame, patterns: dict) -> pd.DataFrame:
    """신파일에 키워드 적용.

    - 브랜칭 패턴: 신파일의 단일 행을 여러 행으로 분리
    - 단독 키워드: 해당 행의 키워드 필터링 컬럼 업데이트
    """
    print(f'\n=== 2단계: 신파일에 키워드 적용 ===')
    print(f'신파일 원본 행수: {len(df_new)}')

    df = df_new.copy()
    branching = patterns['branching']
    solo = patterns['solo']

    # Track operations
    split_count = 0
    update_count = 0
    missing_count = 0

    # --- Process branching patterns ---
    # For each branching group, find the target row in new file and split it
    rows_to_insert = []  # (insert_after_index, new_rows_list)
    indices_to_remove = set()

    for (kb, ws_old), old_rows in branching.items():
        # Find matching row(s) in new file by KB
        kb_matches = df[df['KB_마케팅신업종'] == kb]

        if len(kb_matches) == 0:
            print(f'  [MISSING] KB not found in new file: {kb}')
            missing_count += 1
            continue

        # Among KB matches, find the one with keywords or best WS match
        # Strategy: prefer rows that already have keywords, otherwise match by WS similarity
        target_idx = None
        target_row = None

        # First: look for exact KB match with existing keyword
        for idx, row in kb_matches.iterrows():
            kw_val = row.get('키워드 필터링')
            if pd.notna(kw_val) and str(kw_val).strip():
                target_idx = idx
                target_row = row
                break

        # Second: if no keyword match, try WS prefix matching
        if target_idx is None and ws_old:
            ws_parts_old = ws_old.split('>')
            best_score = 0
            for idx, row in kb_matches.iterrows():
                ws_new = row.get('왓섭_카테고리 분류 (최대 5단계)')
                if pd.isna(ws_new):
                    continue
                ws_parts_new = str(ws_new).split('>')
                # Count matching prefix levels
                score = sum(
                    1 for a, b in zip(ws_parts_old, ws_parts_new)
                    if a.strip() == b.strip()
                )
                if score > best_score:
                    best_score = score
                    target_idx = idx
                    target_row = row

        # Third: if still no match, just take the first KB match
        if target_idx is None:
            target_idx = kb_matches.index[0]
            target_row = kb_matches.iloc[0]

        # Build replacement rows (split the target row)
        new_rows = []
        for old_row_data in old_rows:
            new_row = target_row.copy()
            kw_filter = format_keyword_filter(old_row_data['inc_kw'], old_row_data['exc_kw'])
            new_row['키워드 필터링'] = kw_filter
            new_rows.append(new_row)

        indices_to_remove.add(target_idx)
        rows_to_insert.append((target_idx, new_rows))
        split_count += 1

        ws_new_display = target_row.get('왓섭_카테고리 분류 (최대 5단계)', 'N/A')
        print(f'  [SPLIT] KB: {kb} | WS: {ws_new_display} -> {len(new_rows)}행')

    # --- Process solo keyword rows ---
    for (kb, ws_old), old_row_data in solo.items():
        kb_matches = df[df['KB_마케팅신업종'] == kb]

        if len(kb_matches) == 0:
            print(f'  [MISSING] KB not found: {kb}')
            missing_count += 1
            continue

        # Find best matching row
        target_idx = None

        # If WS is empty in old file, match by KB with no WS or keyword presence
        if not ws_old:
            for idx, row in kb_matches.iterrows():
                ws_new = row.get('왓섭_카테고리 분류 (최대 5단계)')
                if pd.isna(ws_new) or not str(ws_new).strip():
                    # Check if this row already has a keyword or not
                    kw_val = row.get('키워드 필터링')
                    if pd.notna(kw_val) and str(kw_val).strip():
                        target_idx = idx
                        break
                    elif target_idx is None:
                        target_idx = idx
        else:
            # Match by WS similarity
            ws_parts_old = ws_old.split('>')
            best_score = 0
            for idx, row in kb_matches.iterrows():
                if idx in indices_to_remove:
                    continue
                ws_new = row.get('왓섭_카테고리 분류 (최대 5단계)')
                if pd.isna(ws_new):
                    continue
                ws_parts_new = str(ws_new).split('>')
                score = sum(
                    1 for a, b in zip(ws_parts_old, ws_parts_new)
                    if a.strip() == b.strip()
                )
                if score > best_score:
                    best_score = score
                    target_idx = idx

        if target_idx is None:
            # Fallback: first KB match not already processed
            for idx in kb_matches.index:
                if idx not in indices_to_remove:
                    target_idx = idx
                    break

        if target_idx is None:
            print(f'  [MISSING] No available row for KB: {kb}')
            missing_count += 1
            continue

        kw_filter = format_keyword_filter(old_row_data['inc_kw'], old_row_data['exc_kw'])
        old_kw = df.at[target_idx, '키워드 필터링']
        df.at[target_idx, '키워드 필터링'] = kw_filter
        update_count += 1

        ws_display = df.at[target_idx, '왓섭_카테고리 분류 (최대 5단계)']
        change_marker = '(changed)' if str(old_kw) != str(kw_filter) else '(same)'
        print(f'  [UPDATE] KB: {kb} | WS: {ws_display} -> 키워드: {repr(kw_filter)[:50]} {change_marker}')

    # --- Build final DataFrame with splits ---
    # Sort inserts by index (reverse to maintain position stability)
    rows_to_insert.sort(key=lambda x: x[0], reverse=True)

    # Convert to list of rows for easier manipulation
    result_rows = []
    df_indices = list(df.index)

    for idx in df_indices:
        if idx in indices_to_remove:
            # Replace with split rows
            for insert_idx, new_rows in rows_to_insert:
                if insert_idx == idx:
                    result_rows.extend(new_rows)
                    break
        else:
            result_rows.append(df.loc[idx])

    df_result = pd.DataFrame(result_rows).reset_index(drop=True)

    print(f'\n결과: 원본 {len(df_new)}행 -> 처리후 {len(df_result)}행')
    print(f'  분리: {split_count}건, 업데이트: {update_count}건, 미매칭: {missing_count}건')

    return df_result


def step3_save(df_result: pd.DataFrame, output_path: Path):
    """키워드 적용된 신파일 저장."""
    print(f'\n=== 3단계: 파일 저장 ===')
    df_result.to_excel(str(output_path), index=False, sheet_name='카테고리매핑_취합본_수정')
    print(f'출력: {output_path.name} ({len(df_result)}행)')


def step4_convert(input_path: Path, output_path: Path):
    """rule_converter로 변환."""
    print(f'\n=== 4단계: rule_converter 변환 ===')
    sys.path.insert(0, str(BASE_DIR))
    from rule_converter import convert
    convert(str(input_path), str(output_path))


def step5_validate(converted_path: Path, df_old: pd.DataFrame):
    """변환된 파일과 구파일 키워드 비교 검증."""
    print(f'\n=== 5단계: 검증 ===')

    df_converted = pd.read_excel(converted_path, sheet_name='마케팅신업종룰')

    # Get keyword rows from old file
    has_kw_old = df_old['포함 키워드'].notna() | df_old['제외 키워드'].notna()
    old_kw_rows = df_old[has_kw_old].copy()

    # Get keyword rows from converted file
    has_kw_conv = df_converted['포함 키워드'].notna() | df_converted['제외 키워드'].notna()
    conv_kw_rows = df_converted[has_kw_conv].copy()

    print(f'구파일 키워드 행: {len(old_kw_rows)}')
    print(f'변환 파일 키워드 행: {len(conv_kw_rows)}')
    print(f'구파일 총 행: {len(df_old)}')
    print(f'변환 파일 총 행: {len(df_converted)}')

    # Compare keywords row by row based on KB + keyword content
    match_count = 0
    diff_count = 0
    missing_count = 0

    def normalize_kw(kw):
        """키워드 정규화: 공백/줄바꿈 통일"""
        if pd.isna(kw) or not str(kw).strip():
            return None
        parts = sorted([p.strip() for p in str(kw).replace('\r', '').split('\n') if p.strip()])
        return '\n'.join(parts)

    print(f'\n--- 상세 비교 ---')
    for _, old_row in old_kw_rows.iterrows():
        old_kb = old_row['KB_마케팅신업종']
        old_inc = normalize_kw(old_row['포함 키워드'])
        old_exc = normalize_kw(old_row['제외 키워드'])
        old_ws = old_row['왓섭_카테고리 분류(최대 5단계)']

        # Find matching row in converted file
        conv_matches = conv_kw_rows[conv_kw_rows['KB_마케팅신업종'] == old_kb]

        found = False
        for _, conv_row in conv_matches.iterrows():
            conv_inc = normalize_kw(conv_row['포함 키워드'])
            conv_exc = normalize_kw(conv_row['제외 키워드'])

            if conv_inc == old_inc and conv_exc == old_exc:
                match_count += 1
                found = True
                print(f'  MATCH  룰ID={old_row["룰ID"]} KB={old_kb}')
                break

        if not found:
            # Check if there's a partial match
            if len(conv_matches) > 0:
                diff_count += 1
                print(f'  DIFF   룰ID={old_row["룰ID"]} KB={old_kb}')
                print(f'         구: inc={repr(old_inc)[:60]} exc={repr(old_exc)[:60]}')
                for _, conv_row in conv_matches.iterrows():
                    conv_inc = normalize_kw(conv_row['포함 키워드'])
                    conv_exc = normalize_kw(conv_row['제외 키워드'])
                    print(f'         변: inc={repr(conv_inc)[:60]} exc={repr(conv_exc)[:60]}')
            else:
                missing_count += 1
                print(f'  MISSING 룰ID={old_row["룰ID"]} KB={old_kb}')

    print(f'\n--- 검증 결과 요약 ---')
    print(f'MATCH:   {match_count}/{len(old_kw_rows)}')
    print(f'DIFF:    {diff_count}/{len(old_kw_rows)}')
    print(f'MISSING: {missing_count}/{len(old_kw_rows)}')
    print(f'총 검증: {match_count + diff_count + missing_count}/{len(old_kw_rows)}')


def main():
    # Load data
    print('구파일 로딩...')
    df_old = pd.read_excel(OLD_FILE, sheet_name='마케팅신업종룰')
    print('신파일 로딩...')
    df_new = pd.read_excel(NEW_FILE, sheet_name='카테고리매핑_취합본_수정')

    # Step 1
    patterns = step1_extract_keyword_patterns(df_old)

    # Step 2
    df_result = step2_apply_keywords(df_new, patterns)

    # Step 3
    step3_save(df_result, OUTPUT_FILE)

    # Step 4
    step4_convert(OUTPUT_FILE, CONVERTED_FILE)

    # Step 5
    step5_validate(CONVERTED_FILE, df_old)


if __name__ == '__main__':
    main()
