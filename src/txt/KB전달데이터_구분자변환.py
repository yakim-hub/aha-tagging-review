"""
KB 국민카드 왓섭 가맹점풍성화 데이터 구분자 변환 스크립트

DB에서 부가정보/평가정보 데이터를 로드하여 TXT, Excel 형식으로 내보내기
- TXT: |==| 구분자 사용
- 분할 저장: 450MB 또는 50만행 기준

Usage:
    python KB전달데이터_구분자변환.py --baseymd 202511
    python KB전달데이터_구분자변환.py --baseymd 202511 --common    # 부가정보만
    python KB전달데이터_구분자변환.py --baseymd 202511 --review    # 평가정보만
"""

import os
import sys
import argparse
import logging
import warnings
from pathlib import Path
from functools import reduce

import pandas as pd
import numpy as np

# 프로젝트 루트(mart_v2) 경로 설정
def setup_project_path():
    """프로젝트 루트를 sys.path에 추가"""
    project_root = Path(__file__).resolve().parent.parent
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

setup_project_path()

from db_utils import NcpDB
from schemas import DB, TableNames

# 경고 무시 및 pandas 설정
warnings.filterwarnings('ignore')
pd.set_option('display.max_rows', 500)
pd.set_option('display.max_columns', None)
pd.set_option('display.width', None)
pd.set_option('display.max_colwidth', None)

# 로깅 설정
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s'
)
logger = logging.getLogger(__name__)


def _common_query(baseymd: str, table: str) -> str:
    """부가정보 SELECT 쿼리 반환."""
    return f"""
        SELECT
              '{baseymd}' as 기준년월
            , 가맹점번호
            , 왓섭_대분류_카테고리명
            , 왓섭_중분류_카테고리명
            , 왓섭_소분류_카테고리명
            , 왓섭_세분류_카테고리명
            , 왓섭_세세분류_카테고리명
            , 마케팅신업종대분류구분명
            , 마케팅신업종중분류구분명
            , 마케팅신업종세분류구분명
            , 마케팅신업종세세분류구분명
            , 마케팅신업종세세분류구분코드
            , 왓섭_가맹점명
            , 왓섭_사업자등록번호
            , 왓섭_도로명우편번호
            , 왓섭_도로명주소
            , 왓섭_위도
            , 왓섭_경도
            , coalesce(왓섭_브랜드_여부, 0) as 왓섭_브랜드_여부
            , 왓섭_브랜드명
            , coalesce(왓섭_직영_여부, 0) as 왓섭_직영_여부
            , 왓섭_예약_가능_여부
            , 왓섭_배달_가능_여부
            , 왓섭_포장_가능_여부
            , 왓섭_주차_가능_여부
            , 왓섭_동물_출입_가능_여부
            , 왓섭_가맹점대표연락처
            , 왓섭_월요일_영업시간
            , 왓섭_화요일_영업시간
            , 왓섭_수요일_영업시간
            , 왓섭_목요일_영업시간
            , 왓섭_금요일_영업시간
            , 왓섭_토요일_영업시간
            , 왓섭_일요일_영업시간
            , 왓섭_공휴일_영업시간
            , 왓섭_정기휴무일
            , 왓섭_카드_결제_가능_여부
            , 왓섭_lblbp페이_결제_가능_여부 as 왓섭_카카오페이_결제_가능_여부
            , 왓섭_obwfs페이_결제_가능_여부 as 왓섭_네이버페이_결제_가능_여부
            , 왓섭_제로페이_결제_가능_여부
            , 왓섭_온누리상품권_결제_가능_여부
            , 왓섭_지역화폐_결제_가능_여부
            , 왓섭_대표메뉴명
            , 왓섭_대표메뉴금액
            , 왓섭_주요_해시태그
            , 왓섭_표준산업분류코드
            , null as 왓섭_가맹점풍성화정보1
            , null as 왓섭_가맹점풍성화정보2
            , null as 왓섭_가맹점풍성화정보3
            , null as 왓섭_가맹점풍성화정보4
            , null as 왓섭_가맹점풍성화정보5
            , null as 왓섭_가맹점풍성화정보6
            , null as 왓섭_가맹점풍성화정보7
            , null as 왓섭_가맹점풍성화정보8
            , null as 왓섭_가맹점풍성화정보9
            , null as 왓섭_가맹점풍성화정보10
            , null as 왓섭_가맹점풍성화정보11
            , null as 왓섭_가맹점풍성화정보12
            , null as 왓섭_가맹점풍성화정보13
            , null as 왓섭_가맹점풍성화정보14
            , null as 왓섭_가맹점풍성화정보15
            , null as 왓섭_가맹점풍성화정보16
            , null as 왓섭_가맹점풍성화정보17
            , null as 왓섭_가맹점풍성화정보18
            , null as 왓섭_가맹점풍성화정보19
            , null as 왓섭_가맹점풍성화정보20
            , null as 왓섭_가맹점풍성화정보21
            , null as 왓섭_가맹점풍성화정보22
            , null as 왓섭_가맹점풍성화정보23
            , null as 왓섭_가맹점풍성화정보24
            , null as 왓섭_가맹점풍성화정보25
            , null as 왓섭_가맹점풍성화정보26
            , null as 왓섭_가맹점풍성화정보27
            , null as 왓섭_가맹점풍성화정보28
            , null as 왓섭_가맹점풍성화정보29
            , null as 왓섭_가맹점풍성화정보30
            , KB왓섭매핑여부
            , 폐업여부
            , 왓섭_카테고리코드
            , 왓섭_브랜드코드
            , 왓섭KB가맹점매핑정확도등급
        FROM {table}
    """


def _review_query(baseymd: str, table: str) -> str:
    """평가정보 SELECT 쿼리 반환."""
    return f"""
        SELECT
            '{baseymd}' as 기준년월
            , 가맹점번호
            , 왓섭_온라인평점
            , 왓섭_온라인리뷰수
            , 왓섭_온라인리뷰내용
            , KB왓섭매핑여부
            , 폐업여부
            , 왓섭KB가맹점매핑정확도등급
        FROM {table}
    """


def load_common_data(db: NcpDB, baseymd: str,
                     table: str = f"{DB.MART}.{TableNames.DEFAULT_COMMON_TABLE}") -> pd.DataFrame:
    """DB에서 부가정보 데이터 로드 (하위호환용)."""
    logger.info(f"DB에서 부가정보 데이터를 로드합니다... (테이블: {table})")
    df = db.execute(_common_query(baseymd, table))
    logger.info(f"총 {len(df):,}개의 부가정보 데이터를 로드했습니다.")
    return df


def load_review_data(db: NcpDB, baseymd: str,
                     table: str = f"{DB.MART}.{TableNames.DEFAULT_REVIEW_TABLE}") -> pd.DataFrame:
    """DB에서 평가정보 데이터 로드 (하위호환용)."""
    logger.info(f"DB에서 평가정보 데이터를 로드합니다... (테이블: {table})")
    df = db.execute(_review_query(baseymd, table))
    logger.info(f"총 {len(df):,}개의 평가정보 데이터를 로드했습니다.")
    return df


def _build_delimited_series(df: pd.DataFrame) -> pd.Series:
    """DataFrame을 |==| 구분자로 결합한 Series 반환 (벡터화)

    df.apply(axis=1) 대비 ~16x 빠름.
    """
    df = df.fillna('')
    df_str = df.astype(str)

    # 각 컬럼의 줄바꿈 제거 (벡터화)
    cols = [
        df_str[c].str.replace('\n', ' ', regex=False)
                 .str.replace('\r', ' ', regex=False)
        for c in df_str.columns
    ]
    # reduce로 |==| 결합
    return reduce(lambda a, b: a + '|==|' + b, cols)


def export_single_txt(df_or_series, output_path: str, data_type: str):
    """단일 TXT 파일로 내보내기 (|==| 구분자)

    Args:
        df_or_series: DataFrame 또는 이미 빌드된 Series (재사용 시)
    """
    logger.info(f"{data_type} 단일 TXT 파일 생성 시작: {output_path}")

    if isinstance(df_or_series, pd.DataFrame):
        data_rows = _build_delimited_series(df_or_series)
    else:
        data_rows = df_or_series

    with open(output_path, 'w', encoding='utf-8-sig') as f:
        f.write('\n'.join(data_rows) + '\n')

    logger.info(f"{data_type} 단일 TXT 파일 생성 완료: {output_path}")


def export_split_txt(df_or_series, base_filename: str, data_type: str,
                     max_size_mb: int = 450, start_part: int = 1):
    """분할 TXT 파일로 내보내기 (450MB 미만 단위)

    Args:
        df_or_series: DataFrame 또는 이미 빌드된 Series (재사용 시)
    """
    logger.info(f"{data_type} 분할 TXT 파일 생성 시작")

    if isinstance(df_or_series, pd.DataFrame):
        data_rows = _build_delimited_series(df_or_series)
    else:
        data_rows = df_or_series

    # 바이트 크기를 벡터화로 계산 (행단위 encode 호출 제거)
    # "\n" 1바이트 + BOM 3바이트(첫 행만) 고려
    byte_sizes = data_rows.str.encode('utf-8').str.len() + 1  # +1 for \n

    max_size = max_size_mb * 1024 * 1024 - 3  # BOM 3바이트 제외
    part_idx = start_part
    cumsum = byte_sizes.cumsum()

    # 분할 지점 계산 (벡터화)
    split_points = [0]
    threshold = max_size
    for i, cs in enumerate(cumsum):
        if cs > threshold:
            split_points.append(i)
            threshold = cumsum.iloc[i - 1] + max_size if i > 0 else max_size

    # 파일 저장
    for idx in range(len(split_points)):
        start = split_points[idx]
        end = split_points[idx + 1] if idx + 1 < len(split_points) else len(data_rows)
        chunk = data_rows.iloc[start:end]

        current_file = f"{base_filename}_part{part_idx}.txt"
        with open(current_file, 'w', encoding='utf-8-sig') as f:
            f.write('\n'.join(chunk) + '\n')

        file_size = os.path.getsize(current_file)
        logger.info(f"{current_file} 생성 완료 (크기: {file_size / (1024*1024):.2f}MB)")
        part_idx += 1

    logger.info(f"{data_type} 분할 TXT 파일 생성 완료")


def export_split_excel(df: pd.DataFrame, base_filename: str, data_type: str,
                       chunk_size: int = 500000):
    """분할 Excel 파일로 내보내기 (50만행 단위)"""
    logger.info(f"{data_type} 분할 Excel 파일 생성 시작")

    total_rows = len(df)
    num_files = int(np.ceil(total_rows / chunk_size))

    logger.info(f"총 {total_rows:,}개 행을 {num_files}개의 엑셀 파일로 분할 저장합니다.")

    for i in range(num_files):
        start_row = i * chunk_size
        end_row = min((i + 1) * chunk_size, total_rows)

        # 데이터프레임 분할
        chunk_df = df.iloc[start_row:end_row]

        # 파일명 생성
        output_filename = f"{base_filename}_part{i+1}.xlsx"

        # Excel로 저장
        chunk_df.to_excel(output_filename, index=False)
        logger.info(f"'{output_filename}' 저장 완료 ({start_row + 1:,} ~ {end_row:,} 행)")

    logger.info(f"{data_type} 분할 Excel 파일 생성 완료")


def _stream_export(db: NcpDB, query: str, dat_path: str, base_path: str,
                   data_type: str, chunk_size: int = 200_000,
                   max_split_mb: int = 450):
    """청크 단위로 DB에서 읽으면서 .dat + 분할 TXT 동시 기록 (스트리밍).

    한 번에 전체 DataFrame을 메모리에 올리지 않고, 청크 단위로 읽어서
    .dat 파일과 분할 TXT를 한 패스로 동시 생성. 파일 재읽기 없음.

    최적화:
    - 청크 단위 벡터화 encode로 바이트 크기 계산 (라인별 encode 제거)
    - 분할 지점 간 세그먼트를 join 후 일괄 write (라인별 write 제거)
    - os.path.getsize 제거 → part_size 변수로 추적
    """
    from sqlalchemy import text as sa_text

    logger.info(f"DB에서 {data_type} 스트리밍 로드 시작...")

    max_split_size = max_split_mb * 1024 * 1024
    total_rows = 0
    part_idx = 1
    part_size = 0

    with db.engine.connect() as conn:
        chunks = pd.read_sql(sa_text(query), conn, chunksize=chunk_size)

        with open(dat_path, 'w', encoding='utf-8-sig') as dat_f:
            part_path = f"{base_path}_part{part_idx}.txt"
            part_f = open(part_path, 'w', encoding='utf-8-sig')

            try:
                for i, chunk_df in enumerate(chunks):
                    rows = _build_delimited_series(chunk_df)

                    # 벡터화: 청크 전체의 바이트 크기를 한번에 계산 (+1 = \n)
                    byte_sizes = rows.str.encode('utf-8').str.len() + 1

                    # numpy 배열로 추출 (인덱싱 속도 향상)
                    arr_rows = rows.values
                    arr_bytes = byte_sizes.values
                    seg_start = 0

                    for j in range(len(arr_rows)):
                        if part_size + arr_bytes[j] > max_split_size and part_size > 0:
                            # 현재 세그먼트를 일괄 write
                            if seg_start < j:
                                block = '\n'.join(arr_rows[seg_start:j]) + '\n'
                                dat_f.write(block)
                                part_f.write(block)

                            # 분할 파일 로테이션
                            part_f.close()
                            logger.info(f"  {part_path} ({part_size / (1024*1024):.1f}MB)")
                            part_idx += 1
                            part_path = f"{base_path}_part{part_idx}.txt"
                            part_f = open(part_path, 'w', encoding='utf-8-sig')
                            part_size = 0
                            seg_start = j

                        part_size += arr_bytes[j]

                    # 남은 세그먼트 일괄 write
                    if seg_start < len(arr_rows):
                        block = '\n'.join(arr_rows[seg_start:]) + '\n'
                        dat_f.write(block)
                        part_f.write(block)

                    total_rows += len(chunk_df)
                    logger.info(f"  {data_type} 청크 {i+1}: {total_rows:,}행 처리")
            finally:
                part_f.close()

    logger.info(f"  {part_path} ({part_size / (1024*1024):.1f}MB)")
    logger.info(f"{data_type} 완료: {dat_path} ({total_rows:,}행, {part_idx}개 분할)")

    return total_rows


def process_common_data(db: NcpDB, baseymd: str, output_dir: str,
                        table: str = None,
                        export_single: bool = True,
                        export_split_txt_flag: bool = False,
                        export_excel: bool = False):
    """부가정보 데이터 처리 및 내보내기 (스트리밍)."""
    tbl = table or f"{DB.MART}.{TableNames.DEFAULT_COMMON_TABLE}"
    query = _common_query(baseymd, tbl)

    Path(output_dir).mkdir(parents=True, exist_ok=True)
    base_name = f"DAA_M_TMDAAUH02_WASB_001_{baseymd}"
    base_path = os.path.join(output_dir, base_name)

    return _stream_export(db, query, f"{base_path}.dat", base_path, "부가정보")


def process_review_data(db: NcpDB, baseymd: str, output_dir: str,
                        table: str = None,
                        export_single: bool = True,
                        export_split_txt_flag: bool = True,
                        export_excel: bool = False):
    """평가정보 데이터 처리 및 내보내기 (스트리밍)."""
    tbl = table or f"{DB.MART}.{TableNames.DEFAULT_REVIEW_TABLE}"
    query = _review_query(baseymd, tbl)

    Path(output_dir).mkdir(parents=True, exist_ok=True)
    base_name = f"DAA_M_TMDAAUH01_WASB_001_{baseymd}"
    base_path = os.path.join(output_dir, base_name)

    return _stream_export(db, query, f"{base_path}.dat", base_path, "평가정보")


def main():
    """메인 실행 함수"""
    parser = argparse.ArgumentParser(
        description='KB 국민카드 왓섭 가맹점풍성화 데이터 구분자 변환'
    )
    parser.add_argument(
        '--baseymd',
        type=str,
        required=True,
        help='기준년월 (예: 202511)'
    )
    parser.add_argument(
        '--common',
        action='store_true',
        help='부가정보만 처리'
    )
    parser.add_argument(
        '--review',
        action='store_true',
        help='평가정보만 처리'
    )
    parser.add_argument(
        '--output-dir',
        type=str,
        default='./output/KB국민카드',
        help='출력 디렉토리 (기본값: ./output/KB국민카드)'
    )
    parser.add_argument(
        '--no-single-txt',
        action='store_true',
        help='단일 TXT 파일 생성 안 함'
    )
    parser.add_argument(
        '--no-split-txt',
        action='store_true',
        help='분할 TXT 파일 생성 안 함'
    )
    parser.add_argument(
        '--excel',
        action='store_true',
        help='분할 Excel 파일 생성'
    )

    args = parser.parse_args()

    # 처리 대상 결정 (둘 다 지정 안 하면 둘 다 처리)
    process_common = args.common or (not args.common and not args.review)
    process_review = args.review or (not args.common and not args.review)

    # 내보내기 옵션
    export_single = not args.no_single_txt
    export_split_txt_flag = not args.no_split_txt
    export_excel = args.excel

    # NCP DB 직접 연결
    logger.info("DB 연결 초기화 중...")

    with NcpDB() as db:
        logger.info("DB 연결 성공")

        try:
            # 부가정보 처리
            if process_common:
                logger.info("=" * 60)
                logger.info("부가정보 데이터 처리 시작")
                logger.info("=" * 60)
                process_common_data(
                    db, args.baseymd, args.output_dir,
                    export_single=export_single,
                    export_split_txt_flag=export_split_txt_flag,
                    export_excel=export_excel,
                )

            # 평가정보 처리
            if process_review:
                logger.info("=" * 60)
                logger.info("평가정보 데이터 처리 시작")
                logger.info("=" * 60)
                process_review_data(
                    db, args.baseymd, args.output_dir,
                    export_single=export_single,
                    export_split_txt_flag=export_split_txt_flag,
                    export_excel=export_excel,
                )

            logger.info("=" * 60)
            logger.info("모든 처리가 완료되었습니다.")
            logger.info("=" * 60)

        except Exception as e:
            logger.error(f"처리 중 오류 발생: {e}")
            raise

    logger.info("DB 연결 종료 완료")


if __name__ == '__main__':
    main()
