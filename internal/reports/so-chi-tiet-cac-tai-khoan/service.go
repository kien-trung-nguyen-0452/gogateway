// Package so_chi_tiet_tai_khoan — sổ chi tiết tài khoản (SoChiTietTaiKhoan).
//
// KHÁC BIỆT CỐT LÕI SO VỚI BẢN JAVA CŨ
// ------------------------------------
// AccountLedgerDirectRepository.java có hai khuyết tật mà việc viết lại buộc
// phải xử lý:
//
//  1. BỘ NHỚ — queryForList() nạp toàn bộ dòng vào List<Map<String,Object>>.
//     Mỗi dòng là HashMap ~30 entry (~2KB) nên 1 triệu dòng ≈ 2GB heap TRƯỚC
//     KHI dòng đầu tiên được xử lý.
//
//  2. O(N×M) — lặp lồng nhau qua tài khoản × dòng. 1000 tài khoản × 1tr dòng
//     = 1 tỷ vòng, 99,9% chỉ để `continue`. Dữ liệu đã ORDER BY account_number
//     nhưng thông tin đó bị bỏ phí.
//
// Bản Go tận dụng thứ tự sẵn có: mọi dòng của một tài khoản nằm liền nhau nên
// dùng máy trạng thái một lượt. O(M), bộ nhớ hằng số.
package so_chi_tiet_tai_khoan

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

//go:embed query.sql
var queryTemplate string

//go:embed query_opening.sql
var openingTemplate string

//go:embed staging_source.sql
var stagingSourceExpr string

// factSourceExpr là giá trị {{GL_SOURCE}} mặc định — đọc thẳng fact table.
const factSourceExpr = "eb_dwh.fact_gl_entry_line AS f FINAL"

var (
	uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

	// Số hiệu tài khoản CÓ THỂ chứa khoảng trắng và gạch ngang: "154 - TT" là
	// một tài khoản THẬT, tồn tại song song với "154".
	//
	// Dùng danh sách CHẶN thay vì CHO PHÉP: không kiểm soát được quy ước đặt
	// số hiệu của từng khách hàng, nhưng kiểm soát được ký tự nguy hiểm.
	accountPattern = regexp.MustCompile(`^[^'"\\\x00-\x1f]{1,50}$`)

	currencyPattern = regexp.MustCompile(`^[0-9A-Za-z]{2,10}$`)
	clusterPattern  = regexp.MustCompile(`^[0-9A-Za-z._-]{1,50}$`)
)

type Service struct {
	conn clickhouse.Conn

	// useStaging: true = doc tu eb_staging.stg_general_ledger(_detail) thay vi
	// eb_dwh.fact_gl_entry_line - xem staging_source.sql va
	// config.SoChiTietTaiKhoanUseStaging. Dung tam thoi khi pipeline fact loi.
	useStaging bool

	// stagingCompanies: CompanyID (chu thuong) chay duong staging du useStaging
	// = false - nhom end tester, xem config.SoChiTietTaiKhoanStagingCompanyIDs.
	stagingCompanies map[string]struct{}
}

func NewService(conn clickhouse.Conn, useStaging bool, stagingCompanyIDs []string) *Service {
	source := "fact (eb_dwh.fact_gl_entry_line)"
	if useStaging {
		source = "staging (eb_staging.stg_general_ledger...)"
	}
	log.Printf("so-chi-tiet-cac-tai-khoan: GL source = %s [bien moi truong SO_CHI_TIET_TAI_KHOAN_DATA_SOURCE]", source)
	staging := make(map[string]struct{}, len(stagingCompanyIDs))
	for _, id := range stagingCompanyIDs {
		staging[strings.ToLower(id)] = struct{}{}
	}
	if len(staging) > 0 {
		log.Printf("so-chi-tiet-cac-tai-khoan: %d cong ty chay staging [SO_CHI_TIET_TAI_KHOAN_STAGING_COMPANY_IDS]", len(staging))
	}
	return &Service{conn: conn, useStaging: useStaging, stagingCompanies: staging}
}

// stagingFor: request nay doc tu staging khi bat toan cuc, hoac khi cong ty
// chinh nam trong danh sach tester.
func (s *Service) stagingFor(p QueryParams) bool {
	if s.useStaging {
		return true
	}
	_, ok := s.stagingCompanies[strings.ToLower(p.PrimaryCompanyID)]
	return ok
}

type driverRows interface {
	Scan(dest ...any) error
}

type QueryParams struct {
	CompanyIDs          []string // đã swap UUID phía Java
	PrimaryCompanyID    string
	AccountNumbers      []string
	FromDate            string // YYYY-MM-DD
	ToDate              string // YYYY-MM-DD
	CurrencyID          string // "TH" = tất cả
	IsFinancialBook     int    // 1 = sổ tài chính, 0 = sổ quản trị
	IsDependent         int    // 1 = gộp đơn vị phụ thuộc
	GroupSameItem       int    // 1 = cộng gộp bút toán cùng chứng từ
	IsParentNode        bool   // true = expand xuống tài khoản con
	ClusterID           string // multi-cluster, rỗng = không lọc
	AccountingStartDate string // YYYY-MM-DD, có thể rỗng
}

// =============================================================================
// ENTRYPOINT
// =============================================================================

// GetSoChiTiet gom toàn bộ kết quả vào slice. Chỉ dùng cho báo cáo nhỏ.
//
// CẢNH BÁO: sổ chi tiết cả năm nhiều tài khoản có thể vài trăm nghìn dòng. Ở
// quy mô đó phải dùng StreamSoChiTiet, nếu không sẽ lặp lại đúng vấn đề bộ nhớ
// của bản Java cũ.
func (s *Service) GetSoChiTiet(ctx context.Context, p QueryParams) ([]Row, int64, error) {
	var result []Row
	elapsedMs, err := s.StreamSoChiTiet(ctx, p, func(row Row) error {
		result = append(result, row)
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return result, elapsedMs, nil
}

// StreamSoChiTiet gọi onRow cho TỪNG dòng ngay khi dựng xong, không gom vào
// slice. Dùng chung cho cả gRPC streaming lẫn HTTP NDJSON.
func (s *Service) StreamSoChiTiet(
	ctx context.Context, p QueryParams, onRow func(Row) error,
) (int64, error) {
	return s.StreamSoChiTietWithTotal(ctx, p, nil, onRow)
}

// StreamSoChiTietWithTotal giống StreamSoChiTiet, thêm onTotal: gọi ĐÚNG MỘT LẦN,
// TRƯỚC dòng đầu tiên, với tổng số dòng báo cáo sẽ phát ra (kể cả dòng SDDK/Cộng/
// SDCK/Tổng cộng) — để client hiện tiến độ "Đã tải x/y dòng" ngay từ đầu.
//
// Tổng lấy từ countByAccount (câu đếm gọn chạy SONG SONG với tra cứu đầu kỳ và
// truy vấn chi tiết) rồi suy ra số dòng tổng hợp đúng theo luật của walker — xem
// expectedRowCount. Câu đếm lỗi thì chỉ ghi log và bỏ qua onTotal, báo cáo vẫn
// chạy bình thường. onTotal = nil thì không chạy câu đếm.
func (s *Service) StreamSoChiTietWithTotal(
	ctx context.Context, p QueryParams, onTotal func(int64) error, onRow func(Row) error,
) (int64, error) {
	if err := validateParams(p); err != nil {
		return 0, err
	}
	start := time.Now()

	typeLedger, noCol := 1, "no_mbook"
	if p.IsFinancialBook == 1 {
		typeLedger, noCol = 0, "no_fbook"
	}

	// resolveCompanyScope và expandAccounts không phụ thuộc lẫn nhau (một cái
	// cần CompanyIDs/PrimaryCompanyID, cái kia cần PrimaryCompanyID+AccountNumbers
	// gốc) — chạy song song để không cộng dồn round-trip ClickHouse tuần tự.
	var (
		companyIDs          []string
		accounts            = p.AccountNumbers
		scopeErr, expandErr error
	)
	var wgScope sync.WaitGroup
	wgScope.Add(2)
	go func() {
		defer wgScope.Done()
		companyIDs, scopeErr = s.resolveCompanyScope(ctx, p)
	}()
	go func() {
		defer wgScope.Done()
		accounts, expandErr = s.resolveAccounts(ctx, p.PrimaryCompanyID, p.AccountNumbers)
	}()
	wgScope.Wait()
	if scopeErr != nil {
		return 0, fmt.Errorf("resolve company scope: %w", scopeErr)
	}
	if expandErr != nil {
		return 0, fmt.Errorf("expand accounts: %w", expandErr)
	}

	accounts = cleanAccounts(accounts)
	if len(accounts) == 0 {
		return 0, fmt.Errorf("khong con tai khoan nao sau khi loc")
	}
	for _, a := range accounts {
		if !accountPattern.MatchString(a) {
			return 0, fmt.Errorf("so hieu tai khoan khong hop le: %q", a)
		}
	}

	// Truy vấn CHI TIẾT chỉ phụ thuộc companyIDs/accounts/typeLedger (đã có) chứ
	// không phụ thuộc số dư đầu kỳ, nên khởi chạy ngay song song với hai tra cứu
	// bên dưới; thời gian tổng ≈ max(đầu kỳ, chi tiết) thay vì cộng dồn. Dòng
	// chi tiết chỉ được ĐỌC sau khi số dư đầu kỳ xong (walker cần sddkMap).
	staging := s.stagingFor(p)
	detailSQL := buildDetailQuery(companyIDs, accounts, p, typeLedger, noCol, staging)
	detailCtx, cancelDetail := context.WithCancel(ctx)
	defer cancelDetail()
	detailCh := make(chan detailResult, 1)
	go func() {
		r, e := s.conn.Query(queryCtx(detailCtx, staging), detailSQL)
		detailCh <- detailResult{rows: r, err: e}
	}()

	// Câu đếm chỉ cần detailSQL nên khởi chạy ngay, song song với hai tra cứu
	// bên dưới và với truy vấn chi tiết — chỉ đợi kết quả ngay trước dòng đầu.
	countCtx, cancelCount := context.WithCancel(ctx)
	defer cancelCount()
	var countCh chan countResult
	if onTotal != nil {
		countCh = make(chan countResult, 1)
		go func() {
			byAcc, e := s.countByAccount(queryCtx(countCtx, staging), detailSQL)
			countCh <- countResult{byAccount: byAcc, err: e}
		}()
	}

	// resolveAccountInfo và loadOpeningBalances cũng độc lập với nhau (chỉ
	// cùng phụ thuộc companyIDs/accounts đã có ở trên) — chạy song song.
	var (
		kindMap         map[string]int32
		nameMap         map[string]string
		sddkMap         map[string]balance
		infoErr, balErr error
	)
	var wgLookup sync.WaitGroup
	wgLookup.Add(2)
	go func() {
		defer wgLookup.Done()
		kindMap, nameMap, infoErr = s.resolveAccountInfo(ctx, p.PrimaryCompanyID, accounts, accountNameColumn(p.FromDate))
	}()
	go func() {
		defer wgLookup.Done()
		sddkMap, balErr = s.loadOpeningBalances(ctx, companyIDs, accounts, p, typeLedger)
	}()
	wgLookup.Wait()
	if infoErr != nil {
		cancelDetail()
		drainDetail(detailCh)
		return 0, fmt.Errorf("resolve account info: %w", infoErr)
	}
	if balErr != nil {
		cancelDetail()
		drainDetail(detailCh)
		return 0, fmt.Errorf("load opening balances: %w", balErr)
	}

	w := &walker{
		onRow:    onRow,
		kindMap:  kindMap,
		nameMap:  nameMap,
		sddkMap:  sddkMap,
		accounts: accounts,
		seen:     make(map[string]bool, len(accounts)),
	}

	detail := <-detailCh
	if detail.err != nil {
		return 0, fmt.Errorf("query error: %w", detail.err)
	}
	rows := detail.rows
	defer rows.Close()

	if countCh != nil {
		c := <-countCh
		if c.err != nil {
			// Không có tổng thì client chỉ mất phần "/y" — không đáng làm hỏng báo cáo.
			log.Printf("so-chi-tiet-cac-tai-khoan: bo qua tong so dong, cau dem loi: %v", c.err)
		} else if total := expectedRowCount(accounts, sddkMap, c.byAccount); total > 0 {
			if err := onTotal(total); err != nil {
				return 0, fmt.Errorf("loi gui tong so dong: %w", err)
			}
		}
	}

	for rows.Next() {
		// Client ngắt giữa chừng thì dừng ngay, không quét nốt phần còn lại.
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}

		d, err := scanRow(rows)
		if err != nil {
			return 0, fmt.Errorf("scan error: %w", err)
		}
		if err := w.push(d); err != nil {
			return 0, fmt.Errorf("loi xu ly dong: %w", err)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("row iteration error: %w", err)
	}

	if err := w.finish(); err != nil {
		return 0, fmt.Errorf("loi ket thuc: %w", err)
	}

	return time.Since(start).Milliseconds(), nil
}

// =============================================================================
// WALKER — máy trạng thái một lượt
// =============================================================================

type walker struct {
	onRow    func(Row) error
	kindMap  map[string]int32
	nameMap  map[string]string
	sddkMap  map[string]balance
	accounts []string
	seen     map[string]bool

	current string
	opening balance

	// running là số dư luỹ kế TÍNH ĐẾN VÀ BAO GỒM dòng chi tiết hiện tại —
	// khởi tạo bằng opening khi mở tài khoản, cộng dồn sau mỗi dòng. Khớp
	// hành vi bản Java cũ (biến closeAmountOC/closeAmount trong vòng lặp):
	// dòng chi tiết đầu tiên = opening + (credit-debit) của chính nó, dòng
	// sau = running của dòng trước + (credit-debit) của nó.
	//
	// TRƯỚC ĐÂY bản Go dùng thẳng `opening` (không đổi) cho applyKindClosing
	// của MỌI dòng chi tiết trong tài khoản → mọi dòng hiện cùng một số dư,
	// sai với báo cáo gốc (mỗi dòng phải hiện số dư SAU khi phát sinh dòng
	// đó).
	running balance

	tc    balance
	hasTC bool

	// ── Tích luỹ cho dòng Tổng cộng ─────────────────────────────────────────
	// Chỉ cộng dồn phát sinh (grandTC) — dòng Tổng cộng KHÔNG cộng số dư cuối
	// kỳ (ClosingDebitAmount/ClosingCreditAmount): cộng số dư cuối kỳ của
	// nhiều tài khoản không cùng bản chất (tài sản, nợ phải trả, doanh thu...)
	// không có ý nghĩa kế toán, khác với cộng phát sinh Nợ/Có vốn cân đối
	// theo nguyên tắc ghi sổ kép.
	grandTC balance

	anyAccount bool
}

func (w *walker) push(d Row) error {
	if d.AccountNumber != w.current {
		if w.current != "" {
			if err := w.closeAccount(); err != nil {
				return err
			}
		}
		if err := w.openAccount(d.AccountNumber); err != nil {
			return err
		}
	}

	kind := w.kind(w.current)
	d.OrderType = OrderTypeDetail
	d.OrderNumber = OrderTypeDetail
	d.AccountCategoryKind = kind
	d.AccountNameWithAccountNumber = w.name(w.current)

	// Cộng dòng hiện tại vào số dư luỹ kế TRƯỚC khi tính Closing cho chính
	// dòng này — running phải phản ánh số dư SAU dòng này.
	w.running.add(balance{
		Debit:      d.DebitAmount.Decimal,
		Credit:     d.CreditAmount.Decimal,
		DebitOrig:  d.DebitAmountOriginal.Decimal,
		CreditOrig: d.CreditAmountOriginal.Decimal,
	})
	applyKindClosing(&d, w.running.net(), w.running.netOrig(), kind)
	if err := w.onRow(d); err != nil {
		return err
	}

	w.tc.add(balance{
		Debit:      d.DebitAmount.Decimal,
		Credit:     d.CreditAmount.Decimal,
		DebitOrig:  d.DebitAmountOriginal.Decimal,
		CreditOrig: d.CreditAmountOriginal.Decimal,
	})
	w.hasTC = true
	return nil
}

func (w *walker) openAccount(acc string) error {
	w.current = acc
	w.seen[acc] = true
	w.tc = balance{}
	w.hasTC = false
	w.opening = w.sddkMap[acc] // zero value nếu không có
	w.running = w.opening      // luỹ kế bắt đầu từ số dư đầu kỳ

	// Dòng SDDK chỉ phát khi khác 0 — giữ đúng hành vi bản Java.
	if w.opening.net().IsZero() && w.opening.netOrig().IsZero() {
		return nil
	}
	w.anyAccount = true
	return w.onRow(w.summaryRow(acc, OrderTypeOpening, "Số dư đầu kỳ",
		w.opening.net(), w.opening.netOrig()))
}

func (w *walker) closeAccount() error {
	acc, kind := w.current, w.kind(w.current)

	if w.hasTC {
		row := Row{
			OrderType:                    OrderTypeTotal,
			OrderNumber:                  OrderTypeTotal,
			Bold:                         true,
			AccountNumber:                acc,
			AccountCategoryKind:          kind,
			AccountNameWithAccountNumber: w.name(acc),
			JournalMemo:                  "Cộng",
			DebitAmount:                  D(w.tc.Debit),
			CreditAmount:                 D(w.tc.Credit),
			DebitAmountOriginal:          D(w.tc.DebitOrig),
			CreditAmountOriginal:         D(w.tc.CreditOrig),
			ExchangeRate:                 D(decimal.Zero),
		}
		if err := w.onRow(row); err != nil {
			return err
		}
	}

	w.grandTC.add(w.tc)

	// SDCK phát khi có SDDK khác 0 HOẶC có phát sinh trong kỳ.
	if w.opening.net().IsZero() && w.opening.netOrig().IsZero() && w.tc.isZero() {
		return nil
	}

	closeNet := w.opening.net().Add(w.tc.Debit).Sub(w.tc.Credit)
	closeOrig := w.opening.netOrig().Add(w.tc.DebitOrig).Sub(w.tc.CreditOrig)

	sdck := w.summaryRow(acc, OrderTypeClosing, "Số dư cuối kỳ", closeNet, closeOrig)
	w.anyAccount = true

	return w.onRow(sdck)
}

func (w *walker) finish() error {
	if w.current != "" {
		if err := w.closeAccount(); err != nil {
			return err
		}
	}

	// Tài khoản CHỈ có SDDK mà không phát sinh trong kỳ KHÔNG hiển thị trên
	// màn hình (yêu cầu nghiệp vụ — tài khoản không hoạt động trong kỳ thì
	// không cần hiện dòng SDDK/SDCK gây rối màn). Vẫn cộng vào Tổng cộng để
	// số liệu tổng phản ánh đúng toàn bộ số dư thật của các tài khoản đã
	// chọn — chỉ ẩn dòng hiển thị, không đổi số liệu tổng.
	//
	// LƯU Ý: vì vậy Tổng cộng có thể KHÔNG khớp phép cộng tay các dòng đang
	// hiển thị trên màn (do có tài khoản ẩn góp vào tổng) — cố ý, đã xác
	// nhận với nghiệp vụ.
	for _, acc := range w.accounts {
		if w.seen[acc] {
			continue
		}
		b, ok := w.sddkMap[acc]
		if !ok || (b.net().IsZero() && b.netOrig().IsZero()) {
			continue
		}
		w.seen[acc] = true
		// Không phát dòng SDDK/SDCK ra màn (yêu cầu nghiệp vụ ở trên), nhưng
		// vẫn đánh dấu anyAccount=true — có tiền thật góp vào Tổng cộng nên
		// dòng Tổng cộng vẫn phải xuất hiện, kể cả khi TOÀN BỘ tài khoản
		// được chọn đều không phát sinh (không thì màn hình trống trơn dù
		// có số dư thật).
		w.anyAccount = true
	}

	return w.emitGrandTotal()
}

// emitGrandTotal phát dòng cuối cùng của báo cáo.
//
// Frontend nhận diện dòng này bằng journalMemo == "Tổng cộng" — chuỗi phải
// khớp CHÍNH XÁC, không thừa khoảng trắng, không đổi hoa thường.
func (w *walker) emitGrandTotal() error {
	// Báo cáo rỗng thì không có gì để tổng — phát dòng toàn số 0 chỉ gây nhiễu.
	if !w.anyAccount {
		return nil
	}

	return w.onRow(Row{
		OrderType:   OrderTypeGrandTotal,
		OrderNumber: OrderTypeGrandTotal,
		Bold:        true,
		JournalMemo: "Tổng cộng",

		DebitAmount:          D(w.grandTC.Debit),
		CreditAmount:         D(w.grandTC.Credit),
		DebitAmountOriginal:  D(w.grandTC.DebitOrig),
		CreditAmountOriginal: D(w.grandTC.CreditOrig),

		// Không cộng ClosingDebitAmount/ClosingCreditAmount (số dư cuối kỳ):
		// đây là số dư của nhiều tài khoản khác bản chất (tài sản, nợ phải
		// trả, doanh thu...) nên cộng lại không có ý nghĩa kế toán — xem
		// ghi chú ở field grandTC phía trên.

		ExchangeRate: D(decimal.Zero),
	})
}

func (w *walker) kind(acc string) int32 {
	if k, ok := w.kindMap[acc]; ok {
		return k
	}
	return KindBoth // mặc định lưỡng tính, khớp bản Java
}

func (w *walker) name(acc string) string {
	if n, ok := w.nameMap[acc]; ok {
		return n
	}
	return acc
}

func (w *walker) summaryRow(
	acc string, orderType int32, memo string, net, netOrig decimal.Decimal,
) Row {
	kind := w.kind(acc)
	r := Row{
		OrderType:                    orderType,
		OrderNumber:                  orderType,
		Bold:                         true,
		AccountNumber:                acc,
		AccountCategoryKind:          kind,
		AccountNameWithAccountNumber: w.name(acc),
		JournalMemo:                  memo,
		DebitAmount:                  D(decimal.Zero),
		CreditAmount:                 D(decimal.Zero),
		DebitAmountOriginal:          D(decimal.Zero),
		CreditAmountOriginal:         D(decimal.Zero),
		ExchangeRate:                 D(decimal.Zero),
	}
	applyKindClosing(&r, net, netOrig, kind)
	return r
}

// applyKindClosing quy đổi số dư thuần sang cặp cột Nợ/Có theo loại tài khoản.
func applyKindClosing(r *Row, net, netOrig decimal.Decimal, kind int32) {
	switch kind {
	case KindDebit:
		r.ClosingDebitAmount, r.ClosingDebitAmountOriginal = D(net), D(netOrig)
		r.ClosingCreditAmount, r.ClosingCreditAmountOriginal = D(decimal.Zero), D(decimal.Zero)
	case KindCredit:
		r.ClosingDebitAmount, r.ClosingDebitAmountOriginal = D(decimal.Zero), D(decimal.Zero)
		r.ClosingCreditAmount, r.ClosingCreditAmountOriginal = D(net.Neg()), D(netOrig.Neg())
	default:
		r.ClosingDebitAmount = D(decimal.Max(net, decimal.Zero))
		r.ClosingDebitAmountOriginal = D(decimal.Max(netOrig, decimal.Zero))
		r.ClosingCreditAmount = D(decimal.Max(net.Neg(), decimal.Zero))
		r.ClosingCreditAmountOriginal = D(decimal.Max(netOrig.Neg(), decimal.Zero))
	}
}

// =============================================================================
// BUILD SQL
// =============================================================================

// buildDetailQuery sinh câu truy vấn chi tiết trong kỳ.
//
// CHẾ ĐỘ GỘP PHẢI KHỚP VỚI Proc_SO_CHI_TIET_CAC_TAI_KHOAN
// -------------------------------------------------------
// Proc gốc có hai biến thể GROUP BY tuỳ @IsDefaultType. Java truyền
// isDefaultType = false, nên đích cần khớp là biến thể 19 cột:
//
//	GL.ReferenceID, GL.TypeID, GL.PostedDate,
//	CASE WHEN @IsFinancialBook = 1 THEN GL.NoFBook ELSE GL.NoMBook END,
//	GL.Date, GL.reason, GLD.AccountCorresponding,
//	GL.InvoiceNo, GL.invoiceDate, GL.exchangeRate,
//	GLD.AccountingObjectCode, GLD.AccountingObjectName,
//	GL.CustomField1..5, GL.IsUnreasonableCost, GLD.Account
//
// Bản này khớp 18/19 cột. Thiếu GL.Date vì fact_gl_entry_line chưa có cột
// tương ứng (ngày chứng từ, khác posted_date là ngày hạch toán) — cần bổ sung
// ở tầng DWH rồi thêm vào đây.
//
// custom_field_detail1..5 KHÔNG nằm trong GROUP BY của proc gốc → giữ any().
//
// HAI RÀNG BUỘC KỸ THUẬT
// ----------------------
//  1. Mọi cột qualify bằng `f.` — alias SELECT che mất cột gốc cùng tên và gây
//     Code 184 khi cột trần xuất hiện trong WHERE.
//  2. Kiểu trả về phải GIỐNG NHAU giữa hai chế độ vì chỉ có một scanRow. Ép cả
//     hai về non-nullable bằng coalesce, rồi scan vào giá trị.
func buildDetailQuery(
	companyIDs, accounts []string, p QueryParams, typeLedger int, noCol string,
	useStaging bool,
) string {
	sql := queryTemplate

	if p.GroupSameItem == 1 {
		// ── CHẾ ĐỘ GỘP ──────────────────────────────────────────────────────
		// concat() với BẤT KỲ đối số Nullable nào sẽ trả về Nullable(String),
		// khác f.line_bk là String thuần → scanRow lệch kiểu. Phải coalesce
		// từng đối số. posted_date là Date không null nên toString() an toàn.
		sql = strings.ReplaceAll(sql, "{{KEY_ID_EXPR}}",
			"concat("+
				"coalesce(toString(f.reference_id), ''), '|', "+
				"f.account_number, '|', "+
				"toString(f.posted_date), '|', "+
				"coalesce(f.invoice_no, ''), '|', "+
				"toString(coalesce(f.is_unreasonable_cost, 0))"+
				")")

		// Các cột dưới đây NẰM TRONG GROUP BY nên tham chiếu trực tiếp.
		// Trước đây dùng any() cho type_id, reason, custom_field1..5 — đó là
		// nguyên nhân ClickHouse gộp nhiều hơn OLTP.
		sql = strings.ReplaceAll(sql, "{{REFERENCE_ID_EXPR}}", "f.reference_id")
		sql = strings.ReplaceAll(sql, "{{TYPE_ID_EXPR}}", "f.type_id")
		sql = strings.ReplaceAll(sql, "{{POSTED_DATE_EXPR}}", "f.posted_date")
		sql = strings.ReplaceAll(sql, "{{NO_EXPR}}", "f."+noCol)
		sql = strings.ReplaceAll(sql, "{{INVOICE_NO_EXPR}}", "f.invoice_no")
		sql = strings.ReplaceAll(sql, "{{INVOICE_DATE_EXPR}}", "f.invoice_date")
		sql = strings.ReplaceAll(sql, "{{REASON_EXPR}}", "f.reason")

		// journal_memo lấy reason (mức header) thay description (mức dòng) —
		// giữ nguyên quy ước bản Java. reason đã trong GROUP BY nên không cần
		// any().
		sql = strings.ReplaceAll(sql, "{{JOURNAL_MEMO_EXPR}}", "f.reason")

		sql = strings.ReplaceAll(sql, "{{ACCOUNT_NUMBER_EXPR}}", "f.account_number")
		sql = strings.ReplaceAll(sql, "{{ACCOUNT_CORRESPONDING_EXPR}}", "f.account_corresponding")

		sql = strings.ReplaceAll(sql, "{{DEBIT_EXPR}}", "sum(coalesce(f.debit_amount, 0))")
		sql = strings.ReplaceAll(sql, "{{CREDIT_EXPR}}", "sum(coalesce(f.credit_amount, 0))")
		sql = strings.ReplaceAll(sql, "{{DEBIT_ORIG_EXPR}}", "sum(coalesce(f.debit_amount_original, 0))")
		sql = strings.ReplaceAll(sql, "{{CREDIT_ORIG_EXPR}}", "sum(coalesce(f.credit_amount_original, 0))")

		// exchange_rate nằm trong GROUP BY nên vẫn Nullable — coalesce để khớp
		// kiểu với chế độ chi tiết.
		sql = strings.ReplaceAll(sql, "{{EXCHANGE_RATE_EXPR}}", "coalesce(f.exchange_rate, 0)")

		// order_priority KHÔNG có trong GROUP BY của proc gốc → any().
		sql = strings.ReplaceAll(sql, "{{ORDER_PRIORITY_EXPR}}", "any(f.order_priority)")

		sql = strings.ReplaceAll(sql, "{{IS_UNREASONABLE_COST_EXPR}}", "f.is_unreasonable_cost")
		// Tra theo accounting_object_id qua dictionary thay vì đọc thẳng
		// accounting_object_code/name (snapshot đóng băng lúc ETL, không tự
		// cập nhật khi đối tượng đổi mã/tên sau đó) — xem staging_source.sql.
		// Proc gốc cũng GROUP BY GLD.AccountingObjectID (không phải theo
		// code/name) nên dùng accounting_object_id vừa khớp gốc vừa là khoá
		// duy nhất cần đưa vào GROUP BY.
		sql = strings.ReplaceAll(sql, "{{AO_CODE_EXPR}}",
			"any(ao.code)")
		sql = strings.ReplaceAll(sql, "{{AO_NAME_EXPR}}",
			"any(ao.name)")

		for i := 1; i <= 5; i++ {
			// custom_field NẰM TRONG GROUP BY của proc gốc.
			sql = strings.ReplaceAll(sql, fmt.Sprintf("{{CF%d}}", i),
				fmt.Sprintf("f.custom_field%d", i))
			// custom_field_detail thì KHÔNG.
			sql = strings.ReplaceAll(sql, fmt.Sprintf("{{CFD%d}}", i),
				fmt.Sprintf("any(f.custom_field_detail%d)", i))
		}

		// Proc gốc trả NULL cho 6 danh mục ở chế độ gộp — không JOIN.
		sql = strings.ReplaceAll(sql, "{{CATALOG_COLUMNS}}", catalogColumnsGrouped)
		sql = strings.ReplaceAll(sql, "{{CATALOG_JOINS}}", "")

		sql = strings.ReplaceAll(sql, "{{GROUP_BY_CLAUSE}}",
			"GROUP BY f.reference_id, f.type_id, f.posted_date, f."+noCol+", "+
				"f.reason, f.account_corresponding, f.invoice_no, f.invoice_date, "+
				"f.exchange_rate, f.accounting_object_id, "+
				"f.custom_field1, f.custom_field2, f.custom_field3, "+
				"f.custom_field4, f.custom_field5, "+
				"f.is_unreasonable_cost, f.account_number")

		// Proc gốc lọc số tiền bằng HAVING, tức SAU khi gộp. Một nhóm gồm +100
		// và -100 sẽ bị loại (tổng bằng 0) — nếu lọc trong WHERE thì cả hai
		// dòng đều khác 0 nên nhóm được giữ lại. Bút toán điều chỉnh hoặc đảo
		// là nơi hay gặp chênh lệch này.
		sql = strings.ReplaceAll(sql, "{{AMOUNT_FILTER}}", "")
		sql = strings.ReplaceAll(sql, "{{HAVING_CLAUSE}}",
			"HAVING sum(coalesce(f.debit_amount, 0))           != 0 "+
				"OR sum(coalesce(f.credit_amount, 0))          != 0 "+
				"OR sum(coalesce(f.debit_amount_original, 0))  != 0 "+
				"OR sum(coalesce(f.credit_amount_original, 0)) != 0")

		// ORDER BY dùng ALIAS, không phải f.* — sau GROUP BY thì cột gốc không
		// tham chiếu trực tiếp được.
		//
		// Thu tu cua Proc_SO_CHI_TIET_CAC_TAI_KHOAN (ORDER BY cuoi proc):
		//   AccountNumber, OrderType, PostedDate, Date, OrderNumber, No, OrderPriority
		// OrderType la hang so o dong chi tiet. Date = GL.Date (ngay chung tu).
		// OrderNumber la CASE "thu truoc chi sau" tinh tren TK + phat sinh No (xem
		// orderNumberExpr), KHONG phai field walker tu sinh. account_number va
		// posted_date da nam trong ORDER BY ngoai (query.sql), day la phan duoi.
		// Them reference_id + account_corresponding + key_id lam khoa phu de thu tu
		// tat dinh: o nhanh gop key_id khong phan biet cac nhom cung chung tu/cung TK
		// khac TK doi ung, nen thieu khoa phu se HOA nhau va dong nhay vi tri
		// (so du luy ke walker.running lech tai dong do).
		sql = strings.ReplaceAll(sql, "{{ORDER_TAIL}}", orderTailGrouped)

	} else {
		// ── CHẾ ĐỘ CHI TIẾT ─────────────────────────────────────────────────
		sql = strings.ReplaceAll(sql, "{{KEY_ID_EXPR}}", "f.line_bk")
		sql = strings.ReplaceAll(sql, "{{REFERENCE_ID_EXPR}}", "f.reference_id")
		sql = strings.ReplaceAll(sql, "{{TYPE_ID_EXPR}}", "f.type_id")
		sql = strings.ReplaceAll(sql, "{{POSTED_DATE_EXPR}}", "f.posted_date")
		sql = strings.ReplaceAll(sql, "{{NO_EXPR}}", "f."+noCol)
		sql = strings.ReplaceAll(sql, "{{INVOICE_NO_EXPR}}", "f.invoice_no")
		sql = strings.ReplaceAll(sql, "{{INVOICE_DATE_EXPR}}", "f.invoice_date")
		sql = strings.ReplaceAll(sql, "{{REASON_EXPR}}", "f.reason")
		sql = strings.ReplaceAll(sql, "{{JOURNAL_MEMO_EXPR}}", "f.description")
		sql = strings.ReplaceAll(sql, "{{ACCOUNT_NUMBER_EXPR}}", "f.account_number")
		sql = strings.ReplaceAll(sql, "{{ACCOUNT_CORRESPONDING_EXPR}}", "f.account_corresponding")

		// coalesce để khớp kiểu với chế độ gộp — xem ghi chú đầu hàm.
		sql = strings.ReplaceAll(sql, "{{DEBIT_EXPR}}", "coalesce(f.debit_amount, 0)")
		sql = strings.ReplaceAll(sql, "{{CREDIT_EXPR}}", "coalesce(f.credit_amount, 0)")
		sql = strings.ReplaceAll(sql, "{{DEBIT_ORIG_EXPR}}", "coalesce(f.debit_amount_original, 0)")
		sql = strings.ReplaceAll(sql, "{{CREDIT_ORIG_EXPR}}", "coalesce(f.credit_amount_original, 0)")
		sql = strings.ReplaceAll(sql, "{{EXCHANGE_RATE_EXPR}}", "coalesce(f.exchange_rate, 0)")

		sql = strings.ReplaceAll(sql, "{{ORDER_PRIORITY_EXPR}}", "f.order_priority")
		sql = strings.ReplaceAll(sql, "{{IS_UNREASONABLE_COST_EXPR}}", "f.is_unreasonable_cost")
		// Xem ghi chú ở nhánh GroupSameItem==1 phía trên.
		sql = strings.ReplaceAll(sql, "{{AO_CODE_EXPR}}",
			"ao.code")
		sql = strings.ReplaceAll(sql, "{{AO_NAME_EXPR}}",
			"ao.name")

		for i := 1; i <= 5; i++ {
			sql = strings.ReplaceAll(sql, fmt.Sprintf("{{CF%d}}", i),
				fmt.Sprintf("f.custom_field%d", i))
			sql = strings.ReplaceAll(sql, fmt.Sprintf("{{CFD%d}}", i),
				fmt.Sprintf("f.custom_field_detail%d", i))
		}

		sql = strings.ReplaceAll(sql, "{{CATALOG_COLUMNS}}", catalogColumnsDetail)
		sql = strings.ReplaceAll(sql, "{{CATALOG_JOINS}}", catalogJoins)

		// Không gộp thì lọc ngay trong WHERE — mỗi dòng đứng độc lập nên không
		// có chuyện tổng triệt tiêu.
		sql = strings.ReplaceAll(sql, "{{AMOUNT_FILTER}}",
			"AND (coalesce(f.debit_amount, 0)           != 0 "+
				"OR coalesce(f.credit_amount, 0)          != 0 "+
				"OR coalesce(f.debit_amount_original, 0)  != 0 "+
				"OR coalesce(f.credit_amount_original, 0) != 0)")
		sql = strings.ReplaceAll(sql, "{{HAVING_CLAUSE}}", "")

		sql = strings.ReplaceAll(sql, "{{GROUP_BY_CLAUSE}}", "")
		// Xem ghi chu o nhanh GroupSameItem==1 ben tren ve thu tu yeu cau.
		sql = strings.ReplaceAll(sql, "{{ORDER_TAIL}}", orderTailDetail)
	}

	return applyCommonPlaceholders(sql, companyIDs, accounts, p, typeLedger, useStaging, true)
}

func buildOpeningQuery(
	companyIDs, accounts []string, p QueryParams, typeLedger int, useStaging bool,
) string {
	return applyCommonPlaceholders(openingTemplate, companyIDs, accounts, p, typeLedger, useStaging, false)
}

func applyCommonPlaceholders(
	sql string, companyIDs, accounts []string, p QueryParams, typeLedger int,
	useStaging bool, pushFromBound bool,
) string {
	accList := quoteJoin(accounts)

	glSource := factSourceExpr
	if useStaging {
		glSource = stagingSourceExpr
	}
	sql = strings.ReplaceAll(sql, "{{GL_SOURCE}}", glSource)

	// Cận dưới ngày của nhánh staging: đẩy CHÍNH vị từ `f.posted_date >= FROM_DATE`
	// của query.sql (f.posted_date = toDate(gl.PostedDate)) vào truy vấn con trước
	// JOIN, để cắt phân vùng/granule thay vì quét cả lịch sử công ty rồi mới lọc.
	// INNER JOIN + vị từ chỉ trên cột gl => kết quả tương đương. CHỈ truy vấn
	// chi tiết (pushFromBound=true); số dư đầu kỳ cần toàn bộ lịch sử trước
	// FROM_DATE nên KHÔNG được đẩy bằng FROM_DATE. Nhánh fact không có
	// placeholder này. (Số dư đầu kỳ có cận dưới RIÊNG — xem
	// {{OPENING_FROM_DATE_BOUND}} bên dưới, không phụ thuộc FROM_DATE/staging.)
	fromBound := ""
	if useStaging && pushFromBound {
		fromBound = "AND toDate(gl.PostedDate) >= toDate('" + p.FromDate + "')"
	}
	sql = strings.ReplaceAll(sql, "{{STAGING_FROM_BOUND}}", fromBound)

	// query_opening.sql không có placeholder STAGING_FROM_BOUND nên không bị
	// đẩy theo FROM_DATE — nhưng vẫn cắt được phân vùng/granule TRƯỚC ngày công
	// ty bắt đầu hạch toán (không có phát sinh thật trước đó, trừ KHÔNG đổi kết
	// quả). query.sql không có placeholder {{OPENING_FROM_DATE_BOUND}} nên
	// ReplaceAll ở đây bỏ qua an toàn khi sql là query.sql.
	sql = strings.ReplaceAll(sql, "{{OPENING_FROM_DATE_BOUND}}", openingFromDateBound(p))

	sql = strings.ReplaceAll(sql, "{{COMPANY_IDS}}", quoteJoin(companyIDs))
	sql = strings.ReplaceAll(sql, "{{FROM_DATE}}", p.FromDate)
	sql = strings.ReplaceAll(sql, "{{TO_DATE}}", p.ToDate)
	sql = strings.ReplaceAll(sql, "{{TYPE_LEDGER}}", fmt.Sprintf("%d", typeLedger))
	sql = strings.ReplaceAll(sql, "{{ACCOUNT_NUMBERS}}", accList)
	sql = strings.ReplaceAll(sql, "{{CURRENCY_FILTER}}", currencyFilter(p.CurrencyID))
	sql = strings.ReplaceAll(sql, "{{CLUSTER_FILTER}}", clusterFilter(p.ClusterID))
	// query_opening.sql không có hai placeholder này, ReplaceAll bỏ qua nếu
	// không tìm thấy nên gọi ở đây là an toàn.
	sql = strings.ReplaceAll(sql, "{{AMOUNT_FILTER}}", "")
	sql = strings.ReplaceAll(sql, "{{HAVING_CLAUSE}}", "")
	return sql
}

// =============================================================================
// TRUY VẤN PHỤ TRỢ
// =============================================================================

func (s *Service) resolveCompanyScope(ctx context.Context, p QueryParams) ([]string, error) {
	if p.IsDependent != 1 {
		return p.CompanyIDs, nil
	}
	sql := fmt.Sprintf(`
		SELECT DISTINCT toString(child_org_id)
		FROM eb_dwh.bridge_org_scope
		WHERE root_org_id = '%s' AND child_org_id != root_org_id`, p.PrimaryCompanyID)

	rows, err := s.conn.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	ids := append([]string{}, p.CompanyIDs...)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return dedupe(ids), rows.Err()
}

func (s *Service) resolveAccounts(
	ctx context.Context, companyID string, requested []string,
) ([]string, error) {
	isParent, err := s.lookupIsParentNode(ctx, companyID, requested)
	if err != nil {
		return nil, err
	}

	leaves := make([]string, 0, len(requested))
	var parents []string
	for _, a := range requested {
		if isParent[a] {
			parents = append(parents, a)
		} else {
			leaves = append(leaves, a)
		}
	}
	if len(parents) == 0 {
		return requested, nil
	}

	descendants, err := s.expandAccounts(ctx, companyID, parents)
	if err != nil {
		return nil, err
	}
	return dedupe(append(leaves, descendants...)), nil
}

func (s *Service) lookupIsParentNode(
	ctx context.Context, companyID string, accounts []string,
) (map[string]bool, error) {
	sql := fmt.Sprintf(`
		SELECT account_number, is_parent_node
		FROM eb_dwh.dim_account
		WHERE company_id = '%s' AND account_number IN (%s) AND is_current = 1`,
		companyID, quoteJoin(accounts))

	rows, err := s.conn.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]bool, len(accounts))
	for rows.Next() {
		var acc string
		var flag uint8
		if err := rows.Scan(&acc, &flag); err != nil {
			return nil, err
		}
		out[acc] = flag != 0
	}
	return out, rows.Err()
}

// expandAccounts mở rộng các tài khoản CHA (đã xác nhận is_parent_node = 1
// qua lookupIsParentNode) xuống tài khoản con theo bridge_account_hierarchy.
// Không tự quyết định cha/lá — resolveAccounts làm việc đó trước khi gọi vào
// đây, nên parents ở đây CHẮC CHẮN toàn tài khoản cha.
func (s *Service) expandAccounts(
	ctx context.Context, companyID string, parents []string,
) ([]string, error) {
	sql := fmt.Sprintf(`
		SELECT DISTINCT b.descendant_account_number
		FROM eb_dwh.bridge_account_hierarchy b
		INNER JOIN eb_dwh.dim_account d
		    ON  d.company_id     = b.company_id
		    AND d.account_number = b.descendant_account_number
		    AND d.is_current     = 1
		    AND d.is_parent_node = 0
		WHERE b.company_id = '%s'
		  AND b.ancestor_account_number IN (%s)`, companyID, quoteJoin(parents))

	rows, err := s.conn.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Bridge chưa build xong → dùng danh sách tài khoản cha gốc (như bản Java).
	if len(out) == 0 {
		return parents, nil
	}
	return out, nil
}

// accountNameColumn chọn cột tên tài khoản trong dim_account theo năm của kỳ
// báo cáo (FromDate).
//
// Chuẩn mực/thông tư mới hiệu lực từ năm 2026 đổi tên một số tài khoản. DWH
// sẽ bổ sung cột account_name_99 để giữ SONG SONG cả tên cũ (account_name_vi,
// vẫn dùng cho dữ liệu trước 2026) lẫn tên mới, không ghi đè.
//
// CẢNH BÁO: cột account_name_99 CHƯA TỒN TẠI trên ClickHouse tại thời điểm
// viết đoạn này (2026-08-23) — báo cáo có FromDate từ năm 2026 trở đi sẽ lỗi
// "column not found" cho đến khi DWH bổ sung cột. Cần phối hợp thời điểm
// deploy với team DWH, không tự ý bật sớm.
func accountNameColumn(fromDate string) string {
	if t, err := time.Parse("2006-01-02", fromDate); err == nil && t.Year() >= 2026 {
		return "account_name_99"
	}
	return "account_name_vi"
}

// resolveAccountInfo lấy CẢ kind lẫn tên trong MỘT truy vấn.
//
// nameCol: xem accountNameColumn — account_name_vi (mặc định) hoặc
// account_name_99 (kỳ báo cáo từ 2026).
func (s *Service) resolveAccountInfo(
	ctx context.Context, companyID string, accounts []string, nameCol string,
) (map[string]int32, map[string]string, error) {
	sql := fmt.Sprintf(`
		SELECT account_number, account_group_kind, %s
		FROM eb_dwh.dim_account
		WHERE company_id = '%s' AND account_number IN (%s) AND is_current = 1`,
		nameCol, companyID, quoteJoin(accounts))

	rows, err := s.conn.Query(ctx, sql)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	kinds := make(map[string]int32, len(accounts))
	names := make(map[string]string, len(accounts))
	for rows.Next() {
		var acc string
		var kind *int32
		var name *string
		if err := rows.Scan(&acc, &kind, &name); err != nil {
			return nil, nil, err
		}
		if kind == nil {
			kinds[acc] = KindBoth
		} else {
			kinds[acc] = *kind
		}
		if name != nil && *name != "" {
			names[acc] = acc + " - " + *name
		} else {
			names[acc] = acc
		}
	}
	return kinds, names, rows.Err()
}

// queryCtx gắn setting riêng cho nhánh staging: JOIN header×detail lúc query
// có thể dựng hash table rất lớn trên prod (hàng trăm triệu dòng), từng OOM
// (MEMORY_LIMIT_EXCEEDED) khi test. grace_hash chia JOIN thành bucket và spill
// ra đĩa khi vượt max_bytes_in_join thay vì vỡ bộ nhớ; chỉ đổi cách thực thi,
// KHÔNG đổi kết quả. Nhánh fact không JOIN nên giữ nguyên.
func queryCtx(ctx context.Context, staging bool) context.Context {
	if !staging {
		return ctx
	}
	return clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"join_algorithm":    "grace_hash",
		"max_bytes_in_join": stagingMaxBytesInJoin,
		// Tắt nạp thống kê part để tối ưu thứ tự JOIN: mỗi truy vấn tốn ~1,5 s (4.230 part: QueryPlanOptimize 0,9 s +
		// JoinOptimize 0,8 s + LoadedStatistics 0,7 s) bất kể lượng dữ liệu. Chỉ đổi kế hoạch, KHÔNG đổi kết quả (đo prod 14/10/2026:
		// kết quả giống hệt 3/3 báo cáo; 1 ngày 2,1 -> 1,0 s; báo cáo nặng 809.884 dòng dòng đầu 34 -> 20 s).
		"allow_statistics_optimize": 0,
	}))
}

// openingStagingCtx: setting riêng cho truy vấn SỐ DƯ ĐẦU KỲ nhánh staging.
// parallel_hash + trần 4 GB (RAM node đã được cấp thêm, chỉ mở cho một số công
// ty nên chấp nhận tốn RAM hơn để nhanh). Vượt trần => lỗi 191, loadOpeningBalances
// chạy lại bằng queryCtx (grace_hash).
func openingStagingCtx(ctx context.Context) context.Context {
	return clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"join_algorithm":            "parallel_hash",
		"max_bytes_in_join":         openingMaxBytesInJoin,
		"allow_statistics_optimize": 0, // xem queryCtx
	}))
}

const openingMaxBytesInJoin = 4 << 30

// stagingMaxBytesInJoin: ngưỡng RAM (byte) cho hash table JOIN trước khi
// grace_hash chia bucket/spill. 1GB để chừa chỗ cho các query song song.
const stagingMaxBytesInJoin = 1 << 30

// orderNumberExpr tái hiện cột OrderNumber ("thu trước chi sau") của
// Proc_SO_CHI_TIET_CAC_TAI_KHOAN: 0 nếu TK là 11x, hoặc 15x nhưng không phải 154x, VÀ
// phát sinh Nợ khác 0; còn lại 1. Dùng ALIAS account_number/debit_amount của SELECT trong
// query.sql (nhánh gộp: debit_amount là SUM, đúng như proc tính trên tổng đã gộp).
const orderNumberExpr = "if(((account_number LIKE '11%') OR (account_number LIKE '15%' AND account_number NOT LIKE '154%')) AND debit_amount != 0, 0, 1)"

// Đuôi ORDER BY (sau account_number, posted_date) theo thứ tự của proc: Date, OrderNumber,
// No, OrderPriority, rồi khoá phụ để kết quả tất định. NULLS FIRST khớp SQL Server (NULL
// đứng trước). Date = GL.Date (staging: voucher_date; fact đã có cột voucher_date); ở
// nhánh gộp voucher_date không nằm trong GROUP BY nên phải dùng min().
const (
	orderTailGrouped = "min(f.voucher_date) ASC NULLS FIRST, " + orderNumberExpr +
		", no ASC NULLS FIRST, order_priority ASC NULLS FIRST, reference_id, account_corresponding, key_id"
	orderTailDetail = "f.voucher_date ASC NULLS FIRST, " + orderNumberExpr +
		", no ASC NULLS FIRST, order_priority ASC NULLS FIRST, reference_id, key_id"
)

// Sáu danh mục trên dòng sổ cái — tra qua ClickHouse Dictionary (eb.dict_expense_item,
// eb.dict_budget_item, eb.dict_eb_organization_unit, eb.dict_cost_set, eb.dict_em_contract,
// eb.dict_statistics_code), cùng tên dictionary mà so-chi-tiet-vat-lieu-hang-hoa/query.sql
// đang dùng để tra đúng 6 danh mục này. Thứ tự cột phải khớp scanRow. Chế độ gộp: proc trả
// NULL → hằng chuỗi rỗng, cùng kiểu String với nhánh chi tiết.
//
// LỊCH SỬ (đã thử lần lượt, không dùng nữa):
//  1. JOIN thẳng CTE ei/bi/eo/cs/em/stc dùng any(ifNull(col, '')) trên bảng gốc eb.expense_item/
//     eb.budget_item/... — any() chọn một dòng vật lý bất kỳ trong số các bản ghi CDC trùng id
//     (ReplacingMergeTree chưa merge, đã xác nhận mọi id có 2 dòng trùng), có thể trúng bản cũ
//     → ra rỗng không ổn định.
//  2. argMax(col, __source_ts_ms)/argMax(col, _version) — cả 2 tên cột đều không tồn tại trên
//     ClickHouse thật ("Unknown identifier").
//  3. FINAL trên bảng nguồn — dedup đúng nhưng countByAccount() chạy LẠI ĐÚNG detailSQL (gồm cả
//     phần CATALOG) để đếm tổng, tức FINAL bị chạy 2 lần/request → quá nặng, khiến câu đếm lỗi/
//     timeout, bị nuốt lỗi (xem comment countByAccount) → mất luôn "total", còn dữ liệu chi tiết
//     vẫn không lên.
//
// dictGetOrDefault chỉ là point-lookup, không JOIN/không merge bảng — rẻ hơn hẳn FINAL, không bị
// nhân đôi chi phí qua countByAccount, cũng không cần biết tên cột version/dedup của bảng gốc.
const (
	zeroUUID = "toUUID('00000000-0000-0000-0000-000000000000')"

	// Không còn JOIN bảng gốc nào nữa — giữ hằng số rỗng để lời gọi ReplaceAll
	// ở buildDetailQuery khỏi phải sửa, {{CATALOG_JOINS}} chỉ còn là chuỗi rỗng.
	catalogJoins = ""

	catalogColumnsDetail = "dictGetOrDefault('eb.dict_expense_item', 'expense_item_code', tuple(ifNull(f.expense_item_id, " + zeroUUID + ")), '') AS expense_item_code, " +
		"dictGetOrDefault('eb.dict_expense_item', 'expense_item_name', tuple(ifNull(f.expense_item_id, " + zeroUUID + ")), '') AS expense_item_name, " +
		"dictGetOrDefault('eb.dict_budget_item', 'budget_item_code', tuple(ifNull(f.budget_item_id, " + zeroUUID + ")), '') AS budget_item_code, " +
		"dictGetOrDefault('eb.dict_budget_item', 'budget_item_name', tuple(ifNull(f.budget_item_id, " + zeroUUID + ")), '') AS budget_item_name, " +
		"dictGetOrDefault('eb.dict_eb_organization_unit', 'organization_unit_code', tuple(ifNull(f.department_id, " + zeroUUID + ")), '') AS organization_unit_code, " +
		"dictGetOrDefault('eb.dict_eb_organization_unit', 'organization_unit_name', tuple(ifNull(f.department_id, " + zeroUUID + ")), '') AS organization_unit_name, " +
		"dictGetOrDefault('eb.dict_cost_set', 'cost_set_code', tuple(ifNull(f.cost_set_id, " + zeroUUID + ")), '') AS cost_set_code, " +
		"dictGetOrDefault('eb.dict_cost_set', 'cost_set_name', tuple(ifNull(f.cost_set_id, " + zeroUUID + ")), '') AS cost_set_name, " +
		"dictGetOrDefault('eb.dict_em_contract', 'no', tuple(ifNull(f.contract_id, " + zeroUUID + ")), '') AS contract_no, " +
		"dictGetOrDefault('eb.dict_statistics_code', 'statistics_code', tuple(ifNull(f.statistics_code_id, " + zeroUUID + ")), '') AS statistics_code_code, " +
		"dictGetOrDefault('eb.dict_statistics_code', 'statistics_code_name', tuple(ifNull(f.statistics_code_id, " + zeroUUID + ")), '') AS statistics_code_name"
	catalogColumnsGrouped = "'' AS expense_item_code, '' AS expense_item_name, " +
		"'' AS budget_item_code, '' AS budget_item_name, " +
		"'' AS organization_unit_code, '' AS organization_unit_name, " +
		"'' AS cost_set_code, '' AS cost_set_name, " +
		"'' AS contract_no, " +
		"'' AS statistics_code_code, '' AS statistics_code_name"
)

// detailResult: kết quả khởi chạy truy vấn chi tiết ở goroutine riêng.
type detailResult struct {
	rows driver.Rows
	err  error
}

// drainDetail đợi truy vấn chi tiết (đã bị hủy context) trả về rồi đóng rows, tránh rò kết nối khi thoát sớm.
func drainDetail(ch <-chan detailResult) {
	if r := <-ch; r.rows != nil {
		_ = r.rows.Close()
	}
}

// Mã lỗi ClickHouse khi bảng hash của JOIN vượt giới hạn / hết RAM truy vấn.
const (
	chErrSetSizeLimitExceeded = 191
	chErrMemoryLimitExceeded  = 241
)

func isJoinMemoryError(err error) bool {
	var ex *clickhouse.Exception
	return errors.As(err, &ex) && (ex.Code == chErrSetSizeLimitExceeded || ex.Code == chErrMemoryLimitExceeded)
}

func (s *Service) loadOpeningBalances(
	ctx context.Context, companyIDs, accounts []string, p QueryParams, typeLedger int,
) (map[string]balance, error) {
	staging := s.stagingFor(p)
	sql := buildOpeningQuery(companyIDs, accounts, p, typeLedger, staging)
	if !staging {
		return s.runOpening(queryCtx(ctx, false), sql)
	}
	// Nhánh staging: parallel_hash nhanh hơn grace_hash ~3 lần ở truy vấn đầu kỳ
	// (đo prod 14/10/2026: 20 s → ~4-6 s, kết quả giống hệt) nhưng KHÔNG spill
	// ra đĩa: vượt max_bytes_in_join thì lỗi. Nên gặp lỗi bộ nhớ/giới hạn JOIN
	// thì chạy lại đúng câu đó bằng grace_hash (chậm nhưng không bao giờ lỗi).
	out, err := s.runOpening(openingStagingCtx(ctx), sql)
	if err != nil && isJoinMemoryError(err) {
		log.Printf("so-chi-tiet-tai-khoan: parallel_hash loi bo nho (%v), chay lai bang grace_hash", err)
		return s.runOpening(queryCtx(ctx, true), sql)
	}
	return out, err
}

func (s *Service) runOpening(ctx context.Context, sql string) (map[string]balance, error) {
	rows, err := s.conn.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]balance)
	for rows.Next() {
		var acc string
		var b balance
		if err := rows.Scan(&acc, &b.Debit, &b.Credit, &b.DebitOrig, &b.CreditOrig); err != nil {
			return nil, err
		}
		out[acc] = b
	}
	return out, rows.Err()
}

// =============================================================================
// ĐẾM TRƯỚC TỔNG SỐ DÒNG
// =============================================================================

// accountCount: số dòng chi tiết và tổng phát sinh của một tài khoản — đủ để
// biết walker sẽ phát những dòng tổng hợp nào cho tài khoản đó.
type accountCount struct {
	rows int64
	tc   balance
}

type countResult struct {
	byAccount map[string]accountCount
	err       error
}

// countByAccount đếm dòng chi tiết theo tài khoản bằng cách bọc CHÍNH detailSQL
// làm truy vấn con — cùng WHERE/GROUP BY/HAVING nên số đếm khớp tuyệt đối với
// số dòng walker nhận, kể cả chế độ cộng gộp bút toán. Chỉ trả về một dòng mỗi
// tài khoản; ORDER BY của truy vấn con không cần thiết khi đã gom nhóm nên
// ClickHouse tự bỏ (query_plan_remove_redundant_sorting).
func (s *Service) countByAccount(ctx context.Context, detailSQL string) (map[string]accountCount, error) {
	sql := "SELECT account_number, toInt64(count()), " +
		"sum(debit_amount), sum(credit_amount), " +
		"sum(debit_amount_original), sum(credit_amount_original) " +
		"FROM (" + detailSQL + ") GROUP BY account_number"
	rows, err := s.conn.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]accountCount)
	for rows.Next() {
		var (
			acc string
			c   accountCount
		)
		if err := rows.Scan(&acc, &c.rows, &c.tc.Debit, &c.tc.Credit, &c.tc.DebitOrig, &c.tc.CreditOrig); err != nil {
			return nil, err
		}
		out[acc] = c
	}
	return out, rows.Err()
}

// expectedRowCount tính đúng số dòng walker sẽ phát ra, theo đúng luật của
// openAccount/closeAccount/finish/emitGrandTotal — SỬA luật ở walker thì phải
// sửa cả ở đây, không thì "x/y" của client lệch với số dòng thật:
//
//   - mỗi tài khoản CÓ phát sinh: các dòng chi tiết, "Cộng" (luôn có),
//     "Số dư đầu kỳ" nếu SDDK khác 0, "Số dư cuối kỳ" nếu SDDK khác 0 hoặc
//     tổng phát sinh khác 0
//   - tài khoản KHÔNG phát sinh: không phát dòng nào
//   - "Tổng cộng": 1 dòng nếu có tài khoản phát SDDK/SDCK, hoặc có tài khoản
//     đã chọn chỉ có SDDK khác 0 (xem finish)
func expectedRowCount(accounts []string, sddk map[string]balance, byAccount map[string]accountCount) int64 {
	var total int64
	anyAccount := false
	for acc, c := range byAccount {
		opening := sddk[acc]
		openingNonZero := !(opening.net().IsZero() && opening.netOrig().IsZero())

		total += c.rows + 1 // chi tiết + "Cộng"
		if openingNonZero {
			total++ // "Số dư đầu kỳ"
			anyAccount = true
		}
		if openingNonZero || !c.tc.isZero() {
			total++ // "Số dư cuối kỳ"
			anyAccount = true
		}
	}
	if !anyAccount {
		for _, acc := range accounts {
			if _, ok := byAccount[acc]; ok {
				continue
			}
			if b, ok := sddk[acc]; ok && !(b.net().IsZero() && b.netOrig().IsZero()) {
				anyAccount = true
				break
			}
		}
	}
	if anyAccount {
		total++ // "Tổng cộng"
	}
	return total
}

// =============================================================================
// SCAN
// =============================================================================

// scanRow đọc một dòng kết quả.
//
// QUY TẮC: cột Nullable BẮT BUỘC scan vào con trỏ, cột không Nullable BẮT BUỘC
// scan vào giá trị. Sai chiều nào cũng lỗi lúc chạy — trình biên dịch không
// bắt được, và thông báo chỉ ra đúng một cột nên phải sửa từng cái nếu không
// đối chiếu trước với system.columns.
//
// Đối chiếu DDL thật của eb_dwh.fact_gl_entry_line:
//
//	line_bk                 String            → string
//	reference_id            Nullable(UUID)    → *uuid.UUID
//	type_id                 Nullable(Int32)   → *int32
//	posted_date             Date              → time.Time        (KHÔNG con trỏ)
//	no_fbook / no_mbook     Nullable(String)  → *string
//	invoice_no              Nullable(String)  → *string
//	invoice_date            Nullable(Date)    → *time.Time
//	reason / description    Nullable(String)  → *string
//	account_number          String            → string           (KHÔNG con trỏ)
//	account_corresponding   Nullable(String)  → *string
//	debit_amount ...        đã coalesce       → decimal.Decimal   (KHÔNG con trỏ)
//	exchange_rate           đã coalesce       → decimal.Decimal   (KHÔNG con trỏ)
//	order_priority          Nullable(Int32)   → *int32
//	is_unreasonable_cost    Nullable(UInt8)   → *uint8            ← KHÔNG phải *int32
//	accounting_object_*     Nullable(String)  → *string
//	custom_field*           Nullable(String)  → *string
//	expense_item_code ...   String (CTE/hằng) → *string           (6 danh mục)
func scanRow(rows driverRows) (Row, error) {
	var (
		keyID                string
		referenceID          *uuid.UUID
		typeID               *int32
		postedDate           time.Time
		no                   *string
		invoiceNo            *string
		invoiceDate          *time.Time
		reason               *string
		journalMemo          *string
		accountNumber        string
		accountCorresponding *string

		// Đã coalesce trong SQL nên không bao giờ NULL.
		debitAmount      decimal.Decimal
		creditAmount     decimal.Decimal
		debitAmountOrig  decimal.Decimal
		creditAmountOrig decimal.Decimal
		exchangeRate     decimal.Decimal

		orderPriority      *int32
		isUnreasonableCost *uint8

		aoCode, aoName *string
		cf             [5]*string
		cfd            [5]*string

		eiCode, eiName   *string
		biCode, biName   *string
		eoCode, eoName   *string
		csCode, csName   *string
		contractNo       *string
		stcCode, stcName *string
	)

	if err := rows.Scan(
		&keyID, &referenceID, &typeID, &postedDate,
		&no, &invoiceNo, &invoiceDate,
		&reason, &journalMemo, &accountNumber, &accountCorresponding,
		&debitAmount, &creditAmount, &debitAmountOrig, &creditAmountOrig,
		&exchangeRate, &orderPriority, &isUnreasonableCost,
		&aoCode, &aoName,
		&cf[0], &cf[1], &cf[2], &cf[3], &cf[4],
		&cfd[0], &cfd[1], &cfd[2], &cfd[3], &cfd[4],
		&eiCode, &eiName, &biCode, &biName, &eoCode, &eoName,
		&csCode, &csName, &contractNo, &stcCode, &stcName,
	); err != nil {
		return Row{}, err
	}

	r := Row{
		KeyID:                keyID,
		ReferenceID:          uuidOrEmpty(referenceID),
		TypeID:               int32OrZero(typeID),
		PostedDate:           postedDate,
		Date:                 postedDate,
		No:                   strOrEmpty(no),
		InvoiceNo:            strOrEmpty(invoiceNo),
		Reason:               strOrEmpty(reason),
		JournalMemo:          strOrEmpty(journalMemo),
		AccountNumber:        accountNumber,
		AccountCorresponding: strOrEmpty(accountCorresponding),

		DebitAmount:          D(debitAmount),
		CreditAmount:         D(creditAmount),
		DebitAmountOriginal:  D(debitAmountOrig),
		CreditAmountOriginal: D(creditAmountOrig),
		ExchangeRate:         D(exchangeRate),

		OrderPriority:        int32OrZero(orderPriority),
		AccountingObjectCode: strOrEmpty(aoCode),
		AccountingObjectName: strOrEmpty(aoName),

		ExpenseItemCode:      strOrEmpty(eiCode),
		ExpenseItemName:      strOrEmpty(eiName),
		BudgetItemCode:       strOrEmpty(biCode),
		BudgetItemName:       strOrEmpty(biName),
		OrganizationUnitCode: strOrEmpty(eoCode),
		OrganizationUnitName: strOrEmpty(eoName),
		CostSetCode:          strOrEmpty(csCode),
		CostSetName:          strOrEmpty(csName),
		ContractNo:           strOrEmpty(contractNo),
		StatisticsCodeCode:   strOrEmpty(stcCode),
		StatisticsCodeName:   strOrEmpty(stcName),
	}

	if invoiceDate != nil {
		r.InvoiceDate = *invoiceDate
	}
	if isUnreasonableCost != nil {
		r.IsUnreasonableCost = fmt.Sprint(*isUnreasonableCost)
	}
	for i := 0; i < 5; i++ {
		r.CustomField[i] = strOrEmpty(cf[i])
		r.CustomFieldDetail[i] = strOrEmpty(cfd[i])
	}
	return r, nil
}

// =============================================================================
// VALIDATE + HELPERS
// =============================================================================

// openingFromDateBound trả về mệnh đề SQL cận dưới ngày cho query_opening.sql
// (rỗng nếu không đủ thông tin để áp — xem resolveOpeningFromDate).
func openingFromDateBound(p QueryParams) string {
	d := resolveOpeningFromDate(p)
	if d == "" {
		return ""
	}
	return "AND f.posted_date >= toDate('" + d + "')"
}

// resolveOpeningFromDate tính cận dưới ngày cho truy vấn SỐ DƯ ĐẦU KỲ:
// (AccountingStartDate - 1 ngày).
//
// Trừ 1 ngày vì KHÔNG có phát sinh thật trước ngày công ty bắt đầu hạch toán
// — cắt bớt KHÔNG đổi kết quả tổng, chỉ giúp ClickHouse bỏ qua phân
// vùng/granule vô ích khi công ty đã dùng phần mềm nhiều năm.
//
// KHÔNG tự suy cận dưới khi AccountingStartDate rỗng (client cũ chưa gửi,
// hoặc lỗi dữ liệu) — ngày bắt đầu hạch toán về nghiệp vụ KHÔNG được phép
// null, nên nếu vẫn gặp rỗng thì coi là bất thường và KHÔNG áp cận dưới nào,
// quét toàn bộ lịch sử (chậm hơn nhưng luôn đúng) thay vì đoán một mốc khác
// (vd đầu năm hiện tại) — đoán sai sẽ cắt mất phát sinh thật của năm trước,
// sai kết quả báo cáo một cách âm thầm.
func resolveOpeningFromDate(p QueryParams) string {
	base := strings.TrimSpace(p.AccountingStartDate)
	if base == "" {
		return ""
	}
	t, err := time.Parse("2006-01-02", base)
	if err != nil {
		return ""
	}
	return t.AddDate(0, 0, -1).Format("2006-01-02")
}

func validateParams(p QueryParams) error {
	if len(p.CompanyIDs) == 0 {
		return fmt.Errorf("companyIds khong duoc rong")
	}
	if p.PrimaryCompanyID == "" {
		return fmt.Errorf("primaryCompanyId khong duoc rong")
	}
	if len(p.AccountNumbers) == 0 {
		return fmt.Errorf("accountNumbers khong duoc rong")
	}

	ids := append([]string{}, p.CompanyIDs...)
	ids = append(ids, p.PrimaryCompanyID)
	for _, id := range ids {
		if !uuidPattern.MatchString(id) {
			return fmt.Errorf("ID khong dung dinh dang UUID: %s", id)
		}
	}

	// Ngày PHẢI parse được, không chỉ kiểm rỗng. Chúng đi thẳng vào chuỗi SQL
	// nên nếu chỉ kiểm rỗng thì {"toDate": "2025-12-31' OR 1=1 --"} sẽ chèn
	// được câu lệnh tuỳ ý.
	from, err := time.Parse("2006-01-02", p.FromDate)
	if err != nil {
		return fmt.Errorf("fromDate phai dang YYYY-MM-DD: %q", p.FromDate)
	}
	to, err := time.Parse("2006-01-02", p.ToDate)
	if err != nil {
		return fmt.Errorf("toDate phai dang YYYY-MM-DD: %q", p.ToDate)
	}
	if to.Before(from) {
		return fmt.Errorf("toDate som hon fromDate")
	}

	if p.CurrencyID != "" && p.CurrencyID != "TH" && !currencyPattern.MatchString(p.CurrencyID) {
		return fmt.Errorf("currencyId khong hop le: %q", p.CurrencyID)
	}
	if p.ClusterID != "" && !clusterPattern.MatchString(p.ClusterID) {
		return fmt.Errorf("clusterId khong hop le: %q", p.ClusterID)
	}
	if p.IsFinancialBook != 0 && p.IsFinancialBook != 1 {
		return fmt.Errorf("isFinancialBook phai la 0 hoac 1")
	}
	if p.GroupSameItem != 0 && p.GroupSameItem != 1 {
		return fmt.Errorf("groupSameItem phai la 0 hoac 1")
	}
	return nil
}

// currencyFilter và clusterFilter dùng chung cho query.sql lẫn
// query_opening.sql, nên bí danh `f` phải giống nhau ở cả hai file.
func currencyFilter(currencyID string) string {
	if currencyID == "" || currencyID == "TH" {
		return ""
	}
	// currencyID đã qua currencyPattern trong validateParams.
	return fmt.Sprintf("AND f.currency_code = '%s'", currencyID)
}

func clusterFilter(clusterID string) string {
	if clusterID == "" {
		return ""
	}
	return fmt.Sprintf("AND f.cluster_id = '%s'", clusterID)
}

func cleanAccounts(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, a := range in {
		a = strings.TrimSpace(a)
		if a == "" || a == "Tất cả" || seen[a] {
			continue
		}
		seen[a] = true
		out = append(out, a)
	}
	return out
}

func dedupe(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, v := range in {
		if seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

func quoteJoin(ids []string) string {
	if len(ids) == 0 {
		return ""
	}
	q := make([]string, len(ids))
	for i, id := range ids {
		q[i] = fmt.Sprintf("'%s'", id)
	}
	return strings.Join(q, ", ")
}

// sqlServerUUIDSwap đảo byte 3 nhóm đầu của UUID (time_low 4B, time_mid 2B,
// time_hi_and_version 2B) — bù cho cách SQL Server UNIQUEIDENTIFIER lưu byte
// khác chuẩn RFC4122. clock_seq + node (8 byte cuối) giữ nguyên.
//
// company_id đã được PHÍA JAVA swap trước khi gửi vào gogateway (xem
// SqlServerUuidSwap.swap/Common.revertUUID bên Java, và comment "đã swap
// UUID phía Java" ở QueryParams.CompanyIDs) nên WHERE khớp đúng cột UUID
// trong ClickHouse. Nhưng reference_id ĐỌC RA từ ClickHouse chưa được ai
// swap lại — nếu trả thẳng ra, UUID bị lệch byte so với ReferenceID thật
// trong OLTP, khiến reflink ở frontend trỏ sai chứng từ. Áp swap này (hàm tự
// nghịch đảo, gọi 2 lần ra lại UUID gốc) ngay tại nguồn để mọi consumer nhận
// đúng UUID mà không cần biết đặc thù SQL Server.
func sqlServerUUIDSwap(u uuid.UUID) uuid.UUID {
	var out uuid.UUID
	out[0], out[1], out[2], out[3] = u[3], u[2], u[1], u[0]
	out[4], out[5] = u[5], u[4]
	out[6], out[7] = u[7], u[6]
	copy(out[8:], u[8:])
	return out
}

func uuidOrEmpty(u *uuid.UUID) string {
	if u == nil {
		return ""
	}
	return sqlServerUUIDSwap(*u).String()
}

func strOrEmpty(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func int32OrZero(v *int32) int32 {
	if v == nil {
		return 0
	}
	return *v
}
