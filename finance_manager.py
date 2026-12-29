"""
[name] finance_manager.py
[purpose] 家計簿アプリ family-sync のバックエンドロジック
    - SpreadSheetOperator: Google Spread Sheetの基本操作
    - Manager: グラフ描画デコレータを持つ中間クラス
    - ExpensesManager: 家計簿の読み書き・分類・グラフ作成
    - LendManager: 個人の立替管理
[referensce]
    https://biz.moneyforward.com/work-efficiency/basic/21627/#PythonGoogle

written by Kohei Yoshida, 2026/06/09
"""
from collections import defaultdict
from datetime import datetime, timedelta
import re
from typing import Iterator

import gspread
from google.oauth2.service_account import Credentials
import japanize_matplotlib
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import numpy as np
import pandas as pd
import seaborn as sns


# Google Sheets APIのアクセス権限スコープ
SCOPES = [
    'https://www.googleapis.com/auth/spreadsheets',
    'https://www.googleapis.com/auth/drive',
]

# 家計簿スプレッドシートの列定義
BANK_COLUMNS = ['日', '内容', 'is_debit', '出金金額', '入金金額', '残高', '大分類', '小分類']
# 目的別口座スプレッドシートの列定義
PURPOSE_ACCOUNT_COLUMNS = ['年月日', '出金金額', '入金金額']
# 立替スプレッドシートの列定義
LEND_COLUMNS = ['年月日', '内容', '出金金額', '大分類', '小分類']

# 銀行CSVの内容（content）識別用プレフィックス
# これらは銀行側のフォーマットに依存しており、変更時はここだけ修正する
DEBIT_PREFIX = 'デビット'           # デビットカード決済の識別子
POINT_USAGE_PREFIX = 'ポイント利用'  # ポイント利用の識別子
PURPOSE_ACCOUNT_PREFIX = '普通　円　'  # 目的別口座への振替の識別子（例: '普通　円　生活防衛費'）

# デビットカードと銀行CSVで許容する日付ズレの最大日数
# 同じ取引でもカードと銀行で記録日が異なることがあるため、この範囲内でマッチングする
DEBIT_GAP_DAYS = 10

# gspreadのHTTPタイムアウト(秒): (接続, 読み取り)。
# 既定はNone(無期限)で、切れた接続を掴むと応答待ちで永久に止まるため明示的に設定する。
GSPREAD_TIMEOUT = (5, 30)

UNCATEGORIZED = '未分類'  # 分類未設定時のデフォルト値



def get_sheet_name(year: int, month: int) -> str:
    """2026, 4などの引数から、sheet_nameとして202604を返す"""

    return str(year) + str(month).rjust(2, '0')


def tune_amount(amount) -> str:
    """2,720、120.0などの金額の揺らぎをstrの数字列に整える"""

    if isinstance(amount, str):
        amount = amount.split('.')[0]  # 2,720.00 -> 2,720
        return str(int(re.sub("\\D", "", amount)))  # 2,720 -> 2720
    elif isinstance(amount, (int, float)):
        return str(int(amount))
    return '0'


def get_date_gap(date1: str, date2: str) -> int:
    """20260412、20260425といった年月日の文字列の日数差を取得する"""

    date1 = datetime.strptime(date1, '%Y%m%d')
    date2 = datetime.strptime(date2, '%Y%m%d')
    return abs((date1 - date2) // timedelta(days=1))


def between_days_generator(min_date: str, max_date: str, margin=10) -> Iterator[str]:
    """min_dateとmax_dateの前後にmarginを加え、その間の年月日を一つずつ返す"""

    min_date = datetime.strptime(min_date, '%Y%m%d')
    max_date = datetime.strptime(max_date, '%Y%m%d')
    min_date -= timedelta(days=margin)
    max_date += timedelta(days=margin)
    between_days = (max_date - min_date) // timedelta(days=1)
    date = min_date
    yield datetime.strftime(date, '%Y%m%d')
    for _ in range(between_days):
        date += timedelta(days=1)
        yield datetime.strftime(date, '%Y%m%d')


class SpreadSheetOperator(object):
    """Google Spread Sheetを操作する基底クラス。
    認証・シート取得・データ書き込みなど、スプレッドシート操作の共通処理をまとめる。
    """

    def __init__(self, service_account_info, scopes=SCOPES) -> None:
        # サービスアカウントの認証情報からGoogle APIの認証を行う
        credentials = Credentials.from_service_account_info(service_account_info, scopes=scopes)
        self.client = gspread.authorize(credentials)
        self.client.set_timeout(GSPREAD_TIMEOUT)

    def get_spread_sheet(self, url):
        """URLからスプレッドシートオブジェクトを取得する"""
        return self.client.open_by_url(url)

    def df_to_matrix(self, df):
        """DataFrameをスプレッドシートへ書き込める形式（ヘッダー + 行リスト）に変換する"""
        return [df.columns.tolist()] + df.values.tolist()

    def full_update(self, work_sheet, values):
        """ワークシートの内容を全て消去し、指定データで上書きする。"""
        work_sheet.clear()
        work_sheet.update(range_name='A1', values=values)

    def get_cell_address(self, row: int, col: int) -> str:
        """行番号・列番号からスプレッドシートのセルアドレスを返す。（例: row=1, col=1 -> 'A1'）
        列はA〜Z（1〜26）のみ対応。範囲外の場合はValueErrorを発生させる。
        """
        if 1 <= col and col <= 26:
            return chr(64+col) + str(row)
        else:
            raise ValueError(f'エクセルの列が足りません。（col={col}）')


class Manager(SpreadSheetOperator):
    """SpreadSheetOperatorを継承し、グラフ描画の共通設定を提供する中間クラス。
    全てのグラフ生成メソッドにfigure_decoratorを適用することで、
    スタイルと日本語フォントの設定を一元管理する。
    """

    def figure_decorator(make_figure):
        """グラフ生成メソッドに共通のスタイル設定を注入するデコレータ。
        全グラフで統一したビジュアルと日本語表示を保証する。
        戻り値の型を問わないため、figureだけでなく辞書を返すメソッドにも適用可能。
        """
        def wrapper(self, *args, **kwargs):
            sns.set_style("darkgrid")
            japanize_matplotlib.japanize()
            fig = make_figure(self, *args, **kwargs)
            return fig
        return wrapper

class ExpensesManager(Manager):
    """家計簿の全機能を担うメインクラス。
    銀行CSVの読み込み・カテゴリ分類・スプレッドシートへの書き込み・グラフ生成を行う。
    Google Spread Sheetを以下の4つのスプレッドシートで管理する:
        - database_ss: 月次の入出金データ（シート名は'202604'形式）
        - purpose_account_ss: 目的別口座の入出金履歴（シート名は口座名）
        - income_categories_ss: 入金カテゴリの定義と候補キーワード
        - cost_categories_ss: 出金カテゴリの定義と候補キーワード
    """

    def __init__(self, database_ss_url, purpose_account_ss_url,
                 income_categories_url, cost_categories_url,
                 bank_columns=BANK_COLUMNS,
                 purpose_account_columns=PURPOSE_ACCOUNT_COLUMNS,
                 debit_prefix=DEBIT_PREFIX,
                 point_usage_prefix=POINT_USAGE_PREFIX,
                 purpose_account_prefix=PURPOSE_ACCOUNT_PREFIX,
                 debit_gap_days=DEBIT_GAP_DAYS,
                 uncategorized=UNCATEGORIZED, start_year=2026, start_month=4, **kwargs):
        # 親クラスの初期化
        super().__init__(**kwargs)

        # まずは必要なdictionary等を定義しておく
        self.income_categories = {}
        self.cost_categories = {}
        self.categories = {}
        self.repr_category_dict = {}
        self.called_worksheets = {}  # 一度呼び出したワークシートのDataFrameをいれる
        self.bank_columns = bank_columns
        self.purpose_account_columns = purpose_account_columns
        self.debit_prefix = debit_prefix
        self.point_usage_prefix = point_usage_prefix
        self.purpose_account_prefix = purpose_account_prefix
        self.debit_gap_days = debit_gap_days
        self.uncategorized = uncategorized

        # スプレッドシートを開く
        self.database_ss = self.get_spread_sheet(database_ss_url)
        self.purpose_account_ss = self.get_spread_sheet(purpose_account_ss_url)
        self.income_categories_ss = self.get_spread_sheet(income_categories_url)
        self.cost_categories_ss = self.get_spread_sheet(cost_categories_url)

        # カテゴリーデータを取得
        self.income_categories = self._get_categories(self.income_categories_ss)
        self.cost_categories = self._get_categories(self.cost_categories_ss)
        # 統合されたカテゴリデータを作成
        self.categories = self._integrate_categories()
        # '2026年4月': '202604'の形式の辞書を取得する
        self.sheet_name_dict = self._get_sheet_name_dict(start_year, start_month)

    def get_database(self, sheet_name: str, reset_sheet_name=False):
        """家計簿スプレッドシートから指定月の入出金データをDataFrameで取得する。
        一度取得したデータはcalled_worksheetsにキャッシュし、APIアクセス回数を削減する。
        reset_sheet_name=Trueを指定するとキャッシュを破棄して再取得する。
        シートが存在しない場合はNoneを返す。

        Args:
            sheet_name: 対象月のシート名（例: '202604'）
            reset_sheet_name: Trueの場合、キャッシュを破棄して再取得する
        Returns:
            DataFrame or None
        """
        if reset_sheet_name:
            self.called_worksheets.pop(sheet_name)  # キャッシュを破棄する
        if sheet_name in self.called_worksheets:
            return self.called_worksheets[sheet_name]  # キャッシュがあればそのまま返す
        else:
            try:
                database_ws = self.database_ss.worksheet(sheet_name)  # シートが存在しない場合はここでエラー
                df = pd.DataFrame(database_ws.get_all_values()[1:], columns=self.bank_columns)
            except gspread.WorksheetNotFound:
                df = None  # シートが見つからなければNoneを返す
            self.called_worksheets[sheet_name] = df  # 取得結果をキャッシュする
            return df


    def decorate_df(self, sheet_name, edit_type=None, color=True):
        """アプリ表示用に整形したDataFrameを返す。
        edit_typeを指定すると出金または入金のみに絞り込む。
        colorをTrueにすると金額列に色付きスタイルを適用する（Streamlit表示用）。
        データが存在しない場合はNoneを返す。
        """
        df = self.get_database(sheet_name)
        decorated_df = df.copy()
        if edit_type == '出金':
            decorated_df = decorated_df[decorated_df['入金金額']=='0']
        elif edit_type == '入金':
            decorated_df = decorated_df[decorated_df['出金金額']=='0']
        if decorated_df.empty:
            return None
        decorated_df['日'] = decorated_df['日'].astype(int)
        decorated_df['金額'] = decorated_df.apply(lambda x: f"-{int(x['出金金額']):,}" if x['出金金額']!='0' else f"+{int(x['入金金額']):,}", axis=1)
        decorated_df['分類'] = decorated_df.apply(lambda x: x['大分類'] if x['大分類']==x['小分類'] else f"{x['大分類']}/{x['小分類']}", axis=1)
        decorated_df = decorated_df[['日', '内容', '金額', '分類']]
        decorated_df = decorated_df.iloc[::-1, :]
        if color:
            decorated_df = decorated_df.style.map(lambda x: 'color: #0275d8' if x[0]=='+' else 'color: #d9534f', subset=['金額'])
        return decorated_df


    def load_bank_csv(self, csv_file):
        """銀行の入出金明細CSVを読み込み、家計簿スプレッドシートを更新する。
        目的別口座への振替（PURPOSE_ACCOUNT_PREFIX）が検出された場合は、
        purpose_account_ssも合わせて更新する。
        """
        bank_df = pd.read_csv(csv_file, encoding='shift-jis', dtype=str).fillna(0)
        expenses_dic = defaultdict(list)  # 入出金の情報を該当のシートごとに格納するdict
        purpose_account_dict = defaultdict(list)   # 目的別口座への入出金を口座名ごとに格納するdic

        for _, row in bank_df.iterrows():  # 銀行からの明細を1行ずつ読み込む
            date = row['日付'].replace('/', '')  # '2026/04/01' -> '20260401'
            sheet_name = date[:6]  # sheet_nameは202604のように管理する
            day = date[6:]
            content = row['内容']
            withdraw = tune_amount(row['出金金額(円)'])  # 金額表示の揺らぎを修正する
            deposit = tune_amount(row['入金金額(円)'])
            balance = tune_amount(row['残高(円)'])

            is_debit = '0'
            if content.startswith(self.debit_prefix):
                is_debit = '1'  # デビットカードの明細はマーキング
            elif content.startswith(self.point_usage_prefix):
                content = self.point_usage_prefix  # 'ポイント利用 (数字)'の表示を'ポイント利用'に統一
            elif content.startswith(self.purpose_account_prefix):  # 目的別口座への入出金を抽出する
                account_name = content[len(self.purpose_account_prefix):]
                purpose_account_dict[account_name].append([date, deposit, withdraw])
            main_category, sub_category = self._identify_category(content)

            expenses_dic[sheet_name].append([
                day,  # 日
                content,  # 内容
                is_debit,  # is_debit
                withdraw,  # 出金金額
                deposit,  # 入金金額
                balance,  # 残高
                main_category,  # 大分類
                sub_category,  # 小分類
            ])
        for sheet_name, values in expenses_dic.items():  # シートごとにエクセルをアップデートする
            values = values[::-1]  # 日付を昇順にする
            pre_df = self.get_database(sheet_name)
            if pre_df is not None:
                post_df = pd.DataFrame(values, columns=self.bank_columns)
                new_df = pd.concat([pre_df, post_df], ignore_index=True)  # 元データと新データを統合
                new_df = new_df.drop_duplicates(subset=['日', '出金金額', '入金金額','残高'])  # 同じ取引を削除
                new_df = new_df.sort_values('日', ascending=True, key=lambda x: x.astype(int))
                values = self.df_to_matrix(new_df)  # エクセル用に成形
            else:
                values = [self.bank_columns] + values
                self.database_ss.add_worksheet(sheet_name, rows=5000, cols=26)  # シートを新規作成
            self.full_update(self.database_ss.worksheet(sheet_name), values)
            self.get_database(sheet_name, reset_sheet_name=True)

        # 目的別口座のスプレッドシートを更新する
        if purpose_account_dict:
            self._update_purpose_account(purpose_account_dict)


    def update_debit_contents(self, debit_csv_path):
        """デビットカードの明細CSVを使って、家計簿のデビット行の内容を更新する。
        銀行CSVではデビット決済の内容が'デビット 43891'のように記録されるため、
        カード明細の'お取引内容'で上書きして可読性を向上させる。
        銀行とカードで記録日がズレることがあるため、DEBIT_GAP_DAYS以内の日付差を許容してマッチングする。
        同じ金額の取引が複数ある場合は、日付が最も近いものから順にマッチングする。
        """
        # まずはデビットカードの明細を取得し、同じ金額ごとに明細の情報（金額、内容）をまとめる
        debit_df = pd.read_csv(debit_csv_path, encoding='shift-jis', dtype=str).fillna(0)
        min_date, max_date = 99999999, 0  # 同じ取引でも銀行とカードの日付はズレる -> 後でサーチする際の範囲を決める
        same_withdraw_debit_dict = defaultdict(list)  # 金額はブレないことから同じ金額の明細を集める
        for _, row in debit_df.iterrows():
            date = row['お取引日'].replace('/', '')  # '20260401'
            int_date = int(date)
            min_date = min(min_date, int_date)
            max_date = max(max_date, int_date)
            content = row['お取引内容']
            withdraw = tune_amount(row['お取引金額'])  # 金額表示の揺らぎを修正する
            same_withdraw_debit_dict[withdraw].append({'date': date, 'content': content})

        # 検索範囲の日付を1日ずつ取得し、デビットカードの履歴と照合する
        min_date, max_date = str(min_date), str(max_date)
        update_batches = defaultdict(list)  # シートごとにbatchを作成して更新する
        # 検索範囲の日付を1日ずつ取得
        for date in between_days_generator(min_date, max_date, margin=self.debit_gap_days):
            sheet_name = date[:6]
            day = date[6:]
            df = self.get_database(sheet_name)
            if df is None:  # ワークシートがなければ次のループへ
                continue

            # DataFrameの中で検索日かつデビット履歴ものを呼び出す
            content_col = self.bank_columns.index('内容') + 1  # 内容が何列目に格納されているかを取得（エクセルは1から数える）
            is_debit_col = self.bank_columns.index('is_debit') + 1  # is_debitが...
            main_category_col = self.bank_columns.index('大分類') + 1  # 大分類が...
            sub_category_col = self.bank_columns.index('小分類') + 1  # 小分類が...
            for df_idx, row in df[(df['日']==day) & (df['is_debit']=='1')].iterrows():
                excel_idx = df_idx + 2  # dataframeからエクセルで行のカウントが2つズレる
                withdraw = row['出金金額']
                for idx, candidate in enumerate(same_withdraw_debit_dict[withdraw]):
                    candidate_date = candidate['date']  # 同じ金額の履歴が内容修正の候補になる
                    date_gap = get_date_gap(date, candidate_date)  # 日付のgapを計算する
                    if date_gap <= self.debit_gap_days:  # 設定した日数より少なければ更新する
                        content_address = self.get_cell_address(excel_idx, content_col)  # エクセルでの住所を取得（ex. A1）
                        is_debit_address = self.get_cell_address(excel_idx, is_debit_col)
                        main_category_address = self.get_cell_address(excel_idx, main_category_col)
                        sub_category_address = self.get_cell_address(excel_idx, sub_category_col)
                        content = candidate['content']
                        main_category, sub_category = self._identify_category(content)
                        update_batches[sheet_name].append({'range': content_address, 'values': [[content]]})
                        update_batches[sheet_name].append({'range': is_debit_address, 'values': [['0']]})
                        update_batches[sheet_name].append({'range': main_category_address, 'values': [[main_category]]})
                        update_batches[sheet_name].append({'range': sub_category_address, 'values': [[sub_category]]})
                        df.loc[df_idx, '内容'] = content  # dfの内容も変えておく
                        df.loc[df_idx, 'is_debit'] = '0'
                        df.loc[df_idx, '大分類'] = main_category
                        df.loc[df_idx, '小分類'] = sub_category
                        same_withdraw_debit_dict[withdraw].pop(idx)  # マッチしたものは候補から消去する
                        break

        # シートごとにbatchで更新することで、効率が上がり、エラーを減らせる
        for sheet_name, update_batch in update_batches.items():
            self.database_ss.worksheet(sheet_name).batch_update(update_batch)

    def update_categories(self, sheet_name, indexes, main, sub, edit_type):
        """指定した行のカテゴリを変更し、スプレッドシートとcategoriesを同時に更新する。
        変更前のカテゴリの候補リストから該当contentを削除し、新しいカテゴリに追加する。
        デビット行はカード明細の内容に変更される前のため、カテゴリ候補の更新対象外とする。
        """
        df = self.get_database(sheet_name)
        current_categories = self._get_categories_from_edit_type(edit_type)
        batch = []
        main_category_col = self.bank_columns.index('大分類') + 1  # 大分類が何列目に格納されているかを取得（エクセルは1から数える）
        sub_category_col = self.bank_columns.index('小分類') + 1
        for index in indexes:
            excel_row = index + 2  # エクセルは1スタートで、1行目は説明があるため2行ズレる
            main_address = self.get_cell_address(excel_row, main_category_col)
            sub_address = self.get_cell_address(excel_row, sub_category_col)
            batch.append({'range': main_address, 'values': [[main]]})
            batch.append({'range': sub_address, 'values': [[sub]]})
            df.loc[index, '大分類'] = main
            df.loc[index, '小分類'] = sub

            # 既存のカテゴリを更新する
            content = df.loc[index, '内容']
            if content.startswith(self.debit_prefix):  # デビットの支払いは更新しない
                continue
            pre_main ,pre_sub = self._identify_category(content)  # 元のカテゴリを取得
            if pre_main != self.uncategorized:  # 未分類でなければ元のカテゴリの候補から消す
                current_categories[pre_main][pre_sub].remove(content)
            current_categories[main][sub].append(content)  # 新しいカテゴリに候補として追加
        self.database_ss.worksheet(sheet_name).batch_update(batch)
        self.categories = self._integrate_categories()  # categoriesを更新
        self.upload_categories()  # 更新したcategoriesで大元のエクセルを更新する


    def upload_categories(self, sheet_name='sheet1'):
        """メモリ上のcategoriesをGoogleスプレッドシートへ書き戻す。
        列ごとに大分類・小分類・候補キーワードの順で格納する。
        update_categoriesの後に必ず呼ばれ、永続化を保証する。
        """
        items = [(self.cost_categories, self.cost_categories_ss),
                 (self.income_categories, self.income_categories_ss)]
        for categories, spread_sheet in items:
            first_column = np.array([['大分類', '小分類', '候補']]).T.tolist()
            batch = [{'range': 'A1:A3', 'values': first_column}]
            col = 2
            for main, sub_categories in categories.items():
                for sub, candidates in sub_categories.items():
                    values = [main, sub] + candidates
                    values = np.array([values]).T.tolist()
                    start_address = self.get_cell_address(1, col)
                    end_address = self.get_cell_address(len(values), col)
                    range_ = f'{start_address}:{end_address}'
                    batch.append({'range': range_, 'values': values})
                    col += 1
            ws = spread_sheet.worksheet(sheet_name)
            ws.clear()
            ws.batch_update(batch)


    def get_repr_category_dict(self, edit_type=None):
        """UIのselectbox用に、カテゴリを'大分類/小分類'形式の文字列をkeyとした辞書で返す。
        大分類と小分類が同じ場合は大分類名のみを表示する。
        edit_typeで入金・出金を絞り込む。
        """

        current_categories = self._get_categories_from_edit_type(edit_type)
        repr_category_dict = {}
        for main, sub_categories in current_categories.items():
            for sub in sub_categories.keys():
                if main == sub:
                    key = main
                else:
                    key = f'{main}/{sub}'
                repr_category_dict[key] = {'main': main, 'sub': sub}
        return repr_category_dict


    @Manager.figure_decorator
    def make_main_pie(self, sheet_name, mode):
        """指定月・指定方向（入金/出金）の大分類別円グラフを作成する。
        金額の多い順に並べ、中央に合計金額を表示するドーナツグラフ形式。
        データがない場合はNoneを返す。
        """
        df = self.get_database(sheet_name)
        if df is None:
            return None
        else:
            df = df.copy()
        mode = mode + '金額'  # 入金 -> 入金金額
        df[mode] = df[mode].astype(int)
        df = df[[mode, '大分類', '小分類']]
        df = df[df[mode] != 0]
        if df.empty:
            return None
        main_grouped = df.groupby('大分類')[mode].sum()
        main_grouped = main_grouped.sort_values(ascending=False)
        sizes = main_grouped.values
        labels = main_grouped.index
        total_value = sum(sizes)  # 合計金額を計算

        fig, ax = plt.subplots()
        ax.pie(sizes, labels=labels, autopct=lambda x: f'{x * sum(sizes) / 100:,.0f}',
            counterclock=False, startangle=90,
            wedgeprops=dict(width=0.7, edgecolor='white'),
            textprops={'fontsize': 11, 'weight': 'bold'})
        ax.text(0, 0, f'Total\n{total_value:,.0f}',
                ha='center', va='center', fontsize=14, fontweight='bold')
        ax.axis('equal')
        return fig

    @Manager.figure_decorator
    def make_main_category_trend_plots(self, cut_off_value=5000):
        """全大分類の月次推移を出金・入金それぞれ積み上げ棒グラフで作成する。
        戻り値は(figure_out, figure_in)のタプル。
        データがない場合はそれぞれNoneを返す。
        """
        df_list = []
        for repr_name, sheet_name in self.sheet_name_dict.items():
            df = self.get_database(sheet_name)
            if df is not None and not df.empty:
                df = df.copy()
                df['対象月'] = repr_name
                df_list.append(df)

        if not df_list:
            return None, None

        combined_df = pd.concat(df_list, ignore_index=True)

        def make_fig(mode):
            """出金または入金の大分類別積み上げ棒グラフを作成する"""
            col = '出金金額' if mode == '出金' else '入金金額'
            target_df = combined_df[combined_df[col] != '0'].copy()
            target_df['金額'] = target_df[col].astype(int)
            # 未分類・振替は除外する
            target_df = target_df[~target_df['大分類'].isin([self.uncategorized, '振替'])]
            if target_df.empty:
                return None

            trend_df = target_df.pivot_table(
                index='対象月',
                columns='大分類',
                values='金額',
                aggfunc='sum'
            ).fillna(0)

            month_order = list(self.sheet_name_dict.keys())
            trend_df = trend_df.reindex(month_order).dropna(how='all')

            if trend_df.empty:
                return None

            fig, ax = plt.subplots()
            trend_df.plot(kind='bar', stacked=True, ax=ax, width=0.5)

            # ブロック内テキスト表示
            for c in ax.containers:
                labels = [
                    f'{int(v):,}' if v >= cut_off_value else ''
                    for v in c.datavalues
                ]
                ax.bar_label(c, labels=labels, label_type='center', fontsize=9, color='black', weight='bold')

            # 棒の上に月合計を表示する
            col_sums = trend_df.sum(axis=1)
            for i, (month, total) in enumerate(col_sums.items()):
                ax.text(i, total, f'{int(total):,}', ha='center', va='bottom',
                        fontsize=9, fontweight='bold')

            ax.set_title(f'{mode}金額の推移', fontsize=13, pad=15)
            ax.set_xlabel('月', fontsize=11)
            labels = [m[2:4]+'/'+m[5:-1] for m in trend_df.index]  # 2026年4月→26/4
            ax.set_xticklabels(labels, rotation=45, ha='right', rotation_mode='anchor')
            ax.set_ylabel('金額（円）', fontsize=11)
            ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda x, p: f'{int(x):,}'))
            ax.grid(axis='y', linestyle='--', alpha=0.5)
            handles, labels = ax.get_legend_handles_labels()
            ax.legend(handles[::-1], labels[::-1], bbox_to_anchor=(1.02, 1), loc='upper left')
            return fig

        return make_fig('出金'), make_fig('入金')

    @Manager.figure_decorator
    def make_sub_category_trend_plot(self, main_category, is_ratio_display,
                                     cut_off_value=3000, cut_off_ratio=5):
        """指定した大分類の小分類別推移を積み上げ棒グラフで作成する。
        is_ratio_display=Trueの場合は金額ではなく割合（%）で表示する。
        cut_off_value/cut_off_ratioより小さい値のラベルは非表示にして視認性を確保する。
        戻り値はfigureと凡例と同じ順番の小分類リストのタプル。
        データがない場合は(None, [])を返す。
        """
        # 全てのシートのデータを結合
        df_list = []
        for repr_name, sheet_name in self.sheet_name_dict.items():
            df = self.get_database(sheet_name)
            if df is not None and not df.empty:
                df = df[df['大分類'] == main_category].copy()
                if not df.empty:
                    df['対象月'] = repr_name
                    df['金額'] = df.apply(lambda x: int(x['出金金額']) if x['出金金額']!='0' else int(x['入金金額']), axis=1)
                    df = df[['対象月', '小分類', '金額']]
                    df_list.append(df)

        if not df_list:
            return None, []

        combined_df = pd.concat(df_list, ignore_index=True)

        # 2. ピボットテーブルで「横軸：対象月、要素：小分類」の形に集計
        trend_df = combined_df.pivot_table(
            index='対象月',
            columns='小分類',
            values='金額',
            aggfunc='sum'
        ).fillna(0)

        # 月の順序をシートの登録順に整列
        month_order = list(self.sheet_name_dict.keys())
        trend_df = trend_df.reindex(month_order).dropna(how='all')

        if trend_df.empty:
            return None, []

        # ラジオボタンが「割合（%）」だった場合、データを100%ベースに変換する
        if is_ratio_display:
            # 各行（月）の合計値で、各要素を割る（行ごとの合計が1.0になるようにする）
            row_sums = trend_df.sum(axis=1)
            trend_df = trend_df.div(row_sums, axis=0) * 100

        # グラフの描画
        fig, ax = plt.subplots()
        trend_df.plot(kind='bar', stacked=True, ax=ax, width=0.5)

        # シンプルに書き換えたブロック内テキスト表示ロジック
        cut_off = cut_off_ratio if is_ratio_display else cut_off_value
        for c in ax.containers:
            # すべての数値をそのままフォーマット変換してラベルにする

            labels = [
                (f'{int(v)}%' if is_ratio_display else f'{int(v):,}')
                if v >= cut_off else ''
                for v in c.datavalues
            ]
            # 各ブロックの中央に文字を配置
            ax.bar_label(c, labels=labels, label_type='center', fontsize=9, color='black', weight='bold')

        # is_ratio_display=Falseの時のみ、棒グラフの上に月ごとの合計金額を表示する
        if not is_ratio_display:
            col_sums = trend_df.sum(axis=1)
            for i, (month, total) in enumerate(col_sums.items()):
                ax.text(i, total, f'{int(total):,}', ha='center', va='bottom',
                        fontsize=9, fontweight='bold')

        # タイトルと軸ラベルの設定
        title = '比率の推移' if is_ratio_display else '金額の推移'
        ax.set_title(title, fontsize=13, pad=15)
        ax.set_xlabel('月', fontsize=11)
        labels = [m[2:4]+'/'+m[5:-1] for m in trend_df.index]  # 2026年4月→26/4
        ax.set_xticklabels(labels, rotation=45, ha='right', rotation_mode='anchor')
        ax.grid(axis='y', linestyle='--', alpha=0.5)

        # 凡例（小分類リスト）を右側に配置
        handles, labels = ax.get_legend_handles_labels()
        ax.legend(handles[::-1], labels[::-1], bbox_to_anchor=(1.02, 1), loc='upper left')

        # 💡 表示形式に応じてY軸のフォーマットを変更
        if not is_ratio_display:
            ax.set_ylabel('金額（円）', fontsize=11)
            ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda x, p: f'{int(x):,}'))
        else:
            ax.set_ylabel('割合（%）', fontsize=11)
            ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda x, p: f'{int(x)}%'))
            ax.set_ylim(0, 100) # 割合のときは0〜100%に固定

        return fig, list(trend_df.columns[::-1])


    @Manager.figure_decorator
    def make_purpose_account_plots(self):
        """目的別口座ごとの残高推移折れ線グラフを作成し、{口座名: figure}の辞書を返す。
        purpose_account_ssの全タブを動的に読み込むため、口座の追加・削除が自動で反映される。
        残高は入金 - 出金の累積和として0起点で計算する。
        データが空のタブはスキップする。
        """
        plot_dict = {}
        for ws in self.purpose_account_ss.worksheets():
            account_name = ws.title
            rows = ws.get_all_values()
            df = pd.DataFrame(rows[1:], columns=self.purpose_account_columns)
            if df.empty:
                continue

            df['年月日'] = pd.to_datetime(df['年月日'], format='%Y%m%d')
            df['入金金額'] = df['入金金額'].astype(int)
            df['出金金額'] = df['出金金額'].astype(int)
            # 日ごとに合計し、終値の残高だけをプロットする
            df = (df.groupby('年月日')[['入金金額', '出金金額']].sum()
                    .sort_index()
                    .reset_index())
            df['残高'] = (df['入金金額'] - df['出金金額']).cumsum()

            fig, ax = plt.subplots()
            ax.plot(df['年月日'], df['残高'], marker='o')
            for _, row in df.iterrows():
                ax.annotate(f'{row["残高"]:,.0f}',
                    xy=(row['年月日'], row['残高']),
                    xytext=(0, 10), textcoords='offset points',
                    fontsize=9, ha='center')
            ax.set_title(f'残高の推移', fontsize=13, pad=15)
            ax.set_xlabel('日付')
            ax.set_ylabel('金額 (円)')
            ax.yaxis.set_major_formatter(ticker.StrMethodFormatter('{x:,.0f}'))
            ax.set_ylim(bottom=0)
            ax.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=3, maxticks=6))
            ax.xaxis.set_major_formatter(mdates.DateFormatter('%Y/%-m/%-d'))  # 例: 26/4/2
            fig.autofmt_xdate(rotation=45, ha='right')
            plot_dict[account_name] = fig

        return plot_dict


    @Manager.figure_decorator
    def make_main_account_plot(self):
        """代表口座（銀行口座）の残高推移折れ線グラフを作成する。
        全月のデータを結合して時系列で表示する。
        データがない場合はNoneを返す。
        """
        df_list = []
        for sheet_name in self.sheet_name_dict.values():
            df = self.get_database(sheet_name)
            if df is not None:
                df = df[['日', '残高']].copy()
                df['年月日'] = df.apply(lambda x: datetime.strptime(sheet_name+x['日'], '%Y%m%d'), axis=1)
                df['残高'] = pd.to_numeric(df['残高'], errors='coerce')  # 空文字をNaNに変換
                df_list.append(df[['年月日', '残高']])

        if not df_list:
            return None

        main_account_df = pd.concat(df_list)
        main_account_df['残高'] = main_account_df['残高'].ffill().dropna().astype(int)

        fig, ax = plt.subplots()
        ax.plot(main_account_df['年月日'], main_account_df['残高'])
        ax.set_title('残高の推移', fontsize=13, pad=15)
        ax.set_xlabel('日付')
        ax.set_ylabel('金額 (円)')
        ax.yaxis.set_major_formatter(ticker.StrMethodFormatter('{x:,.0f}'))
        ax.set_ylim(bottom=0)
        ax.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=3, maxticks=6))
        ax.xaxis.set_major_formatter(mdates.DateFormatter('%Y/%-m/%-d'))  # 例: 26/4/2
        fig.autofmt_xdate(rotation=45, ha='right')
        return fig


    def process_lend_clearance(self, lend_df, user_name):
        """立替データを家計簿シートへ反映し、収支を補正する。
        立替の精算時に呼ばれ、以下の2つのレコードを家計簿に追加する:
            - 支出補正: 立替した支出を元の大分類・小分類で計上する
            - 収入補正: 立替分を給料からの控除として入金に計上する
        立替データは年月日ごとに該当月のシートへ振り分けて書き込む。
        """
        if lend_df.empty:
            return

        # 1. 立替データを書き込み先の sheet_name ごとにグループ化する
        # 例: {'202604': [rows...], '202605': [rows...]}
        sheet_batches = defaultdict(list)

        for _, row in lend_df.iterrows():
            date_str = row['年月日']
            sheet_name = date_str[:6]  # '202605' を抽出
            day = date_str[6:]         # '03' を抽出
            content = row['内容']
            withdraw = row['出金金額']
            main_cat = row['大分類']
            sub_cat = row['小分類']

            # 支出補正レコード
            sheet_batches[sheet_name].append([
                day, f"[立替精算] {content}", '0', withdraw, '0', '0', main_cat, sub_cat
            ])
            # 収入補正レコード
            sheet_batches[sheet_name].append([
                day, f"[立替精算] 給料控除", '0', '0', withdraw, '0', '給料', user_name
            ])

        # 2. グループ化したシートごとにスプレッドシートを更新
        for sheet_name, new_rows in sheet_batches.items():
            df = self.get_database(sheet_name)

            # シートが存在しない場合は、空のベースを作る
            if df is None:
                df = pd.DataFrame(columns=self.bank_columns)

            # 残高欄は空文字にする（精算レコードは残高に影響しないため）
            for row in new_rows:
                row[self.bank_columns.index('残高')] = ''

            # 既存データと結合してアップデート
            post_df = pd.DataFrame(new_rows, columns=self.bank_columns)
            new_df = pd.concat([df, post_df], ignore_index=True)
            new_df = new_df.sort_values('日', ascending=True, key=lambda x: x.astype(int))

            # もしシートが全く存在していなければ新規作成
            try:
                ws = self.database_ss.worksheet(sheet_name)
            except gspread.WorksheetNotFound:
                ws = self.database_ss.add_worksheet(sheet_name, rows=5000, cols=26)

            values = self.df_to_matrix(new_df)
            self.full_update(ws, values)

            # キャッシュをリセット
            self.get_database(sheet_name, reset_sheet_name=True)


    def _get_sheet_name_dict(self, start_year, start_month):
        """アプリ開始月から現在月までの'2026年4月': '202604'形式の辞書を生成する。
        年をまたぐ場合にも対応している。
        """
        now = datetime.now()
        now_year, now_month = now.year, now.month
        sheet_name_dict = {}  # '2026年4月': '202604'の形式で保存する
        if now_year == start_year:
            for month in range(start_month, now_month+1):
                repr_name = f'{now_year}年{month}月'
                sheet_name = get_sheet_name(now_year, month)
                sheet_name_dict[repr_name] = sheet_name
        else:
            for year in range(start_year, now.year+1):
                if year == start_year:
                    min_month, max_month = start_month, 12
                elif year == now_year:
                    min_month, max_month = 1, now_month
                else:
                    min_month, max_month = 1, 12
                for month in range(min_month, max_month+1):
                    repr_name = f'{year}年{month}月'
                    sheet_name = get_sheet_name(year, month)
                    sheet_name_dict[repr_name] = sheet_name
        return sheet_name_dict


    def _update_purpose_account(self, purpose_account_dic):
        """目的別口座への入出金データをスプレッドシートへ書き込む。
        口座名に対応するタブが存在しない場合は自動で新規作成する。
        既存データと結合し、重複を除外してから日付順で書き戻す。
        """
        for account_name, new_rows in purpose_account_dic.items():
            try:
                ws = self.purpose_account_ss.worksheet(account_name)
                pre_df = pd.DataFrame(ws.get_all_values()[1:], columns=self.purpose_account_columns)
            except gspread.WorksheetNotFound:
                ws = self.purpose_account_ss.add_worksheet(account_name, rows=5000, cols=10)
                pre_df = pd.DataFrame(columns=self.purpose_account_columns)

            post_df = pd.DataFrame(new_rows, columns=self.purpose_account_columns)
            new_df = pd.concat([pre_df, post_df], ignore_index=True)
            new_df = new_df.drop_duplicates(subset=self.purpose_account_columns)  # 重複を除外
            new_df = new_df.sort_values('年月日', ascending=True)
            self.full_update(ws, self.df_to_matrix(new_df))


    def _get_categories(self, spread_sheet, sheet_name='sheet1') -> dict:
        """カテゴリスプレッドシートを読み込み、{大分類: {小分類: [候補キーワード]}}形式の辞書を返す。
        スプレッドシートは列単位で管理されており、1列目はヘッダー行のため読み飛ばす。
        候補キーワードは空セルが出現した時点で読み込みを終了する。
        """
        categories = defaultdict(dict)
        work_sheet = spread_sheet.worksheet(sheet_name)
        all_values = work_sheet.get_all_values()
        for row in np.array(all_values).T[1:]:  # 転置して列を行として処理する
            main = row[0]
            sub = row[1]
            candidates = []
            for candidate in row[2:]:
                if candidate:
                    candidates.append(candidate)
                else:
                    break  # 空セルで候補リストの終端と判断する
            categories[main][sub] = candidates
        return categories


    def _integrate_categories(self):
        """入金カテゴリと出金カテゴリを一つの辞書に統合して返す。
        _identify_categoryで入出金両方を横断的に検索するために使用する。
        """
        return dict(**self.income_categories, **self.cost_categories)


    def _identify_category(self, content: str) -> tuple[str, str]:
        """categoriesを使ってcontentの大分類と小分類を取得する"""

        for main, sub_categories in self.categories.items():
            for sub, candidates in sub_categories.items():
                if content in candidates:
                    return main, sub
        return self.uncategorized, self.uncategorized


    def _get_categories_from_edit_type(self, edit_type):
        """入金、または出金というの引数から該当するcategoriesを返す"""

        if edit_type == '出金':
            current_categories = self.cost_categories
        elif edit_type == '入金':
            current_categories = self.income_categories
        else:
            current_categories = self.categories
        return current_categories


class LendManager(Manager):
    """個人の立替を管理するクラス。
    立替を有する個人がそれぞれがインスタンスを持ち、別々のスプレッドシートで管理する。
    permissionフラグにより、自分の立替のみ編集・精算が可能で、相手の立替は閲覧のみ。
    """

    def __init__(self, name, url, permission=False, lend_columns=LEND_COLUMNS, **kwargs):
        # 親クラスの初期化
        super().__init__(**kwargs)

        self.name = name
        self.permission = permission
        self.lend_columns = lend_columns

        self.lend_ws = self._get_work_sheet(url)
        self.lend_df = self._get_lend_df()
        self.cost_sum = self._calc_cost_sum(self.lend_df)


    def add_lend(self, lend_date, content, payment, main, sub):
        """立替データを1件追加し、スプレッドシートへ書き込む。
        追加後は日付順にソートし、cost_sumを再計算する。
        """
        lend_date = lend_date.strftime('%Y%m%d')
        payment = str(payment)
        new_idx = len(self.lend_df)
        new_row = [lend_date, content, payment, main, sub]
        self.lend_df.loc[new_idx] = new_row
        self.lend_df = self.lend_df.sort_values('年月日')
        values = self.df_to_matrix(self.lend_df)
        self.full_update(self.lend_ws, values)
        self.cost_sum = self._calc_cost_sum(self.lend_df)

    def full_override(self, df):
        """立替データを指定のDataFrameで全て上書きする。
        消去モードでの削除操作時に使用する。
        """
        self.lend_df = df
        values = self.df_to_matrix(df)
        self.full_update(self.lend_ws, values)
        self.cost_sum = self._calc_cost_sum(self.lend_df)


    def get_decorated_df(self):
        """アプリ表示用に整形した立替DataFrameを返す。
        年月日を'4月3日'形式に変換し、金額をカンマ区切りで表示する。
        """
        decorated_df = self.lend_df.copy()
        if decorated_df.empty:
            return decorated_df
        decorated_df['日にち'] = decorated_df.apply(lambda x: f"{int(x['年月日'][4:6])}月{int(x['年月日'][6:])}日", axis=1)
        decorated_df['金額'] = decorated_df.apply(lambda x: f"{int(x['出金金額']):,}", axis=1)
        decorated_df['分類'] = decorated_df.apply(lambda x: x['大分類'] if x['大分類']==x['小分類'] else f"{x['大分類']}/{x['小分類']}", axis=1)
        decorated_df = decorated_df[['日にち', '内容', '金額', '分類']]
        return decorated_df


    def clear_lend_data(self):
        """立替データをすべて消去し、スプレッドシートを初期化（空に）する"""
        empty_df = pd.DataFrame(columns=self.lend_columns)
        # クラス内のデータを更新
        self.lend_df = empty_df
        self.cost_sum = 0
        # スプレッドシート側も空の状態で上書き
        values = self.df_to_matrix(empty_df)
        self.full_update(self.lend_ws, values)


    def _get_work_sheet(self, url, sheet_name='sheet1'):
        """立替スプレッドシートのワークシートを取得する。
        シートが見つからない場合は、ユーザーに修正を促すエラーを発生させる。
        """
        try:
            lend_ss = self.get_spread_sheet(url)
            return lend_ss.worksheet(sheet_name)
        except gspread.WorksheetNotFound:
            raise ValueError(f'{self.name}のワークシート名を{sheet_name}に変更して下さい。（{url}）')


    def _get_lend_df(self):
        """スプレッドシートから立替データを読み込み、DataFrameで返す。"""
        return pd.DataFrame(self.lend_ws.get_all_values()[1:], columns=self.lend_columns)


    def _calc_cost_sum(self, df):
        """立替データの出金金額の合計を計算する。dfがNoneの場合はNoneを返す。"""
        if df is None:
            return None
        else:
            return df['出金金額'].astype(int).sum()


if __name__ == '__main__':
    pass
