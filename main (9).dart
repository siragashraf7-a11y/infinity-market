import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math' as math;
import 'dart:typed_data';
import 'dart:ui' as ui;
import 'package:cloud_firestore/cloud_firestore.dart';
import 'package:firebase_core/firebase_core.dart';
import 'package:flutter/material.dart';
import 'package:flutter/rendering.dart' show RenderRepaintBoundary;
import 'package:mobile_scanner/mobile_scanner.dart' show MobileScanner;
import 'package:pdf/pdf.dart';
import 'package:pdf/widgets.dart' as pw;
import 'package:printing/printing.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:url_launcher/url_launcher.dart';
import 'firebase_options.dart';

// ======================= ثوابت وأدوات عامة =======================

const Color kGold = Color(0xFFC9A24B);
const int kBuild = int.fromEnvironment('BUILD_NUMBER', defaultValue: 0);
const String kRepo = 'siragashraf7-a11y/infinity-market';

final GlobalKey<NavigatorState> navKey = GlobalKey<NavigatorState>();
final ValueNotifier<bool> appDark = ValueNotifier<bool>(true);
final String deviceKind = (Platform.isWindows || Platform.isLinux || Platform.isMacOS) ? 'pc' : 'phone';

String _two(int n) => n.toString().padLeft(2, '0');
String fmtDt(DateTime d) => '${d.year}-${_two(d.month)}-${_two(d.day)}  ${_two(d.hour)}:${_two(d.minute)}';
String fmtDay(DateTime d) => '${d.year}-${_two(d.month)}-${_two(d.day)}';
String fmtTs(dynamic t) => t is Timestamp ? fmtDt(t.toDate()) : '-';
DateTime tsOf(Map<String, dynamic> m, [String k = 'ts']) {
  final t = m[k];
  return t is Timestamp ? t.toDate() : DateTime.now();
}

DateTime dayStart(DateTime d) => DateTime(d.year, d.month, d.day);
double? parseNum(TextEditingController c) => double.tryParse(c.text.trim().replaceAll(',', '.'));
String money(double v) => v.toStringAsFixed(2);
String qtyStr(double v) => v == v.roundToDouble() ? v.toStringAsFixed(0) : v.toStringAsFixed(3);
double nd(dynamic v) => v is num ? v.toDouble() : 0.0;
int ni(dynamic v) => v is num ? v.toInt() : 0;
String ns(dynamic v) => '${v ?? ''}'.trim();

String pinHash(String p) {
  var h = 0x811c9dc5;
  for (final c in utf8.encode('mkt:$p')) {
    h ^= c;
    h = (h * 0x01000193) & 0xFFFFFFFF;
  }
  return h.toRadixString(16);
}

const Map<String, String> roleNames = {
  'admin': 'مدير النظام',
  'manager': 'مدير',
  'cashier': 'كاشير',
  'warehouse': 'أمين مخزن',
  'kitchen': 'مطبخ',
  'driver': 'مندوب توصيل',
};

const Map<String, String> payNames = {
  'cash': 'كاش',
  'card': 'فيزا',
  'wallet': 'محفظة / انستا باي',
  'credit': 'آجل',
  'cod': 'الدفع عند الاستلام',
};

const Map<String, String> orderTypeNames = {
  'counter': 'من المحل',
  'pickup': 'استلام من الفرع',
  'delivery': 'توصيل',
};

const List<String> unitNames = ['قطعة', 'كجم', 'علبة', 'كرتونة', 'لتر', 'عبوة'];

class Session {
  static String uid = '';
  static String name = '';
  static String role = '';
  static bool get loggedIn => uid.isNotEmpty;
  static void clear() {
    uid = '';
    name = '';
    role = '';
  }

  static bool can(Set<String> roles) => role == 'admin' || roles.contains(role);
}

// ======================= قراءة البيانات (الكمبيوتر) =======================
// على ويندوز مكتبة Firebase بتقفل البرنامج لما نستخدم الاستماع اللحظي (snapshots)،
// فبنستبدله بقراءة دورية. على الأندرويد بيفضل الاستماع اللحظي.

class _Live {
  final Query<Map<String, dynamic>> q;
  final int serverSeconds;
  _Live(this.q, this.serverSeconds);

  late final StreamController<QuerySnapshot<Map<String, dynamic>>> c =
      StreamController.broadcast(onListen: _start, onCancel: _stop);
  QuerySnapshot<Map<String, dynamic>>? last;
  int lastSig = 0;
  DateTime? serverAt;
  Timer? timer;
  bool busy = false;

  Stream<QuerySnapshot<Map<String, dynamic>>> get stream => c.stream;

  void _start() {
    final l = last;
    if (l != null) {
      Future.microtask(() {
        if (c.hasListener) c.add(l);
      });
    }
    tick(force: true);
    timer = Timer.periodic(const Duration(seconds: 5), (_) => tick());
  }

  void _stop() {
    timer?.cancel();
    timer = null;
  }

  void _emit(QuerySnapshot<Map<String, dynamic>> snap) {
    final sig = snap.docs.map((d) => '${d.id}:${d.data()}').join('|').hashCode;
    if (last == null || sig != lastSig) {
      last = snap;
      lastSig = sig;
      if (c.hasListener) c.add(snap);
    }
  }

  Future<void> tick({bool force = false}) async {
    if (busy) return;
    final now = DateTime.now();
    if (!force && serverAt != null && now.difference(serverAt!).inSeconds < serverSeconds) return;
    busy = true;
    serverAt = now;
    try {
      _emit(await q.get());
    } catch (_) {
      if (last == null) {
        try {
          _emit(await q.get(const GetOptions(source: Source.cache)));
        } catch (_) {}
      }
    } finally {
      busy = false;
    }
  }
}

final Map<String, _Live> _liveMap = {};

Stream<QuerySnapshot<Map<String, dynamic>>> liveQuery(
  String key,
  Query<Map<String, dynamic>> q, {
  int serverSeconds = 60,
}) {
  if (!Platform.isWindows) return q.snapshots();
  return _liveMap.putIfAbsent(key, () => _Live(q, serverSeconds)).stream;
}

void liveRefresh() {
  for (final l in _liveMap.values) {
    if (l.timer != null) l.tick(force: true);
  }
}

void liveRefreshSoon() {
  Future.delayed(const Duration(seconds: 2), liveRefresh);
  Future.delayed(const Duration(seconds: 8), liveRefresh);
}

// ======================= قاعدة البيانات =======================

class Store {
  static String shop = '';
  static final FirebaseFirestore _db = FirebaseFirestore.instance;

  static CollectionReference<Map<String, dynamic>> col(String n) =>
      _db.collection('markets').doc(shop).collection(n);
  static DocumentReference<Map<String, dynamic>> metaDoc(String n) => col('meta').doc(n);
  static WriteBatch batch() => _db.batch();

  static List<Map<String, dynamic>> docsOf(QuerySnapshot<Map<String, dynamic>> s) =>
      [for (final d in s.docs) <String, dynamic>{...d.data(), 'id': d.id}];

  static Stream<List<Map<String, dynamic>>> watch(String key, Query<Map<String, dynamic>> q,
          {int serverSeconds = 60}) =>
      liveQuery('$shop:$key', q, serverSeconds: serverSeconds).map(docsOf);

  static Stream<List<Map<String, dynamic>>>? _products, _customers, _areas, _employees, _suppliers, _users;
  static Stream<List<Map<String, dynamic>>> get products =>
      _products ??= watch('products', col('products'), serverSeconds: 30);
  static Stream<List<Map<String, dynamic>>> get customers =>
      _customers ??= watch('customers', col('customers'), serverSeconds: 60);
  static Stream<List<Map<String, dynamic>>> get areas => _areas ??= watch('areas', col('areas'));
  static Stream<List<Map<String, dynamic>>> get employees => _employees ??= watch('employees', col('employees'));
  static Stream<List<Map<String, dynamic>>> get suppliers => _suppliers ??= watch('suppliers', col('suppliers'));
  static Stream<List<Map<String, dynamic>>> get users => _users ??= watch('users', col('users'));

  /// رقم فاتورة متسلسل لكل جهاز (P للكمبيوتر و M للموبايل) عشان محدش يتكرر
  static Future<String> nextSerial(WriteBatch b, String kind) async {
    final dev = deviceKind == 'pc' ? 'P' : 'M';
    final f = '$kind$dev';
    var n = 0;
    try {
      final s = await metaDoc('counters').get().timeout(const Duration(seconds: 4));
      n = ni(s.data()?[f]);
    } catch (_) {
      n = (DateTime.now().millisecondsSinceEpoch ~/ 1000) % 1000000;
    }
    b.set(metaDoc('counters'), {f: n + 1}, SetOptions(merge: true));
    final pre = kind == 'sale' ? 'INV' : (kind == 'buy' ? 'PUR' : 'DOC');
    return '$pre-$dev${(n + 1).toString().padLeft(6, '0')}';
  }
}

void logAct(String what, [String detail = '']) {
  Store.col('activity').doc().set({
    'ts': Timestamp.now(),
    'by': Session.name,
    'role': Session.role,
    'what': what,
    'detail': detail,
  });
}

// ======================= الإعدادات =======================

class AppSettings {
  static String shopName = 'إنفينيتي ماركت';
  static String phone = '';
  static String address = '';
  static String footer = 'شكراً لزيارتكم';
  static double vat = 0;
  static String currency = 'ج.م';
  static String paper = '80';
  static bool autoPrint = false;

  static Future<void> loadLocal() async {
    final p = await SharedPreferences.getInstance();
    paper = p.getString('paper') ?? paper;
    autoPrint = p.getBool('autoPrint') ?? false;
    appDark.value = p.getBool('dark') ?? true;
    shopName = p.getString('shopName') ?? shopName;
    phone = p.getString('shopPhone') ?? phone;
    address = p.getString('shopAddress') ?? address;
    footer = p.getString('footer') ?? footer;
    vat = p.getDouble('vat') ?? vat;
    currency = p.getString('currency') ?? currency;
  }

  static Future<void> saveLocal() async {
    final p = await SharedPreferences.getInstance();
    await p.setString('paper', paper);
    await p.setBool('autoPrint', autoPrint);
    await p.setBool('dark', appDark.value);
    await p.setString('shopName', shopName);
    await p.setString('shopPhone', phone);
    await p.setString('shopAddress', address);
    await p.setString('footer', footer);
    await p.setDouble('vat', vat);
    await p.setString('currency', currency);
  }

  /// الإعدادات المشتركة بين كل الأجهزة (اسم المحل والضريبة...)
  static Future<void> loadRemote() async {
    try {
      final s = await Store.metaDoc('settings').get().timeout(const Duration(seconds: 6));
      final m = s.data();
      if (m == null) return;
      shopName = ns(m['shopName']).isEmpty ? shopName : ns(m['shopName']);
      phone = ns(m['phone']);
      address = ns(m['address']);
      footer = ns(m['footer']).isEmpty ? footer : ns(m['footer']);
      vat = nd(m['vat']);
      currency = ns(m['currency']).isEmpty ? currency : ns(m['currency']);
      await saveLocal();
    } catch (_) {}
  }

  static void saveRemote() {
    Store.metaDoc('settings').set({
      'shopName': shopName,
      'phone': phone,
      'address': address,
      'footer': footer,
      'vat': vat,
      'currency': currency,
    }, SetOptions(merge: true));
  }
}

// ======================= الثيم والأدوات =======================

ThemeData buildTheme(bool dark) {
  var scheme = ColorScheme.fromSeed(seedColor: kGold, brightness: dark ? Brightness.dark : Brightness.light);
  scheme = dark
      ? scheme.copyWith(
          primary: kGold,
          onPrimary: const Color(0xFF14110A),
          surface: const Color(0xFF0F1012),
          surfaceContainerLowest: const Color(0xFF0A0B0C),
          surfaceContainerLow: const Color(0xFF16181B),
          surfaceContainer: const Color(0xFF1B1D21),
          surfaceContainerHigh: const Color(0xFF212328),
          surfaceContainerHighest: const Color(0xFF2A2C32),
        )
      : scheme.copyWith(
          primary: kGold,
          onPrimary: const Color(0xFF14110A),
          surface: const Color(0xFFF1EEE7),
          surfaceContainerLowest: const Color(0xFFFAF8F3),
          surfaceContainerLow: const Color(0xFFE9E5DB),
          surfaceContainer: const Color(0xFFE4DFD3),
          surfaceContainerHigh: const Color(0xFFDDD7C9),
          surfaceContainerHighest: const Color(0xFFD5CEBE),
        );
  return ThemeData(useMaterial3: true, colorScheme: scheme, visualDensity: VisualDensity.standard);
}

class AppScrollBehavior extends MaterialScrollBehavior {
  const AppScrollBehavior();
  @override
  Set<ui.PointerDeviceKind> get dragDevices => {
        ui.PointerDeviceKind.touch,
        ui.PointerDeviceKind.mouse,
        ui.PointerDeviceKind.stylus,
        ui.PointerDeviceKind.trackpad,
      };
}

class BrandLogo extends StatelessWidget {
  final double size;
  const BrandLogo({super.key, this.size = 100});
  @override
  Widget build(BuildContext context) {
    return Image.asset(
      'assets/logo.png',
      width: size,
      height: size,
      fit: BoxFit.contain,
      errorBuilder: (c, e, s) => Icon(Icons.all_inclusive, size: size * 0.7, color: kGold),
    );
  }
}

class ModuleTile extends StatelessWidget {
  final IconData icon;
  final String label;
  final VoidCallback onTap;
  final Color? color;
  final String? badge;
  const ModuleTile({super.key, required this.icon, required this.label, required this.onTap, this.color, this.badge});

  @override
  Widget build(BuildContext context) {
    final c = color ?? kGold;
    return InkWell(
      borderRadius: BorderRadius.circular(18),
      onTap: onTap,
      child: Padding(
        padding: const EdgeInsets.symmetric(vertical: 4),
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            Stack(
              clipBehavior: Clip.none,
              children: [
                Container(
                  width: 70,
                  height: 70,
                  decoration: BoxDecoration(
                    borderRadius: BorderRadius.circular(20),
                    gradient: LinearGradient(
                      colors: [c, Color.lerp(c, Colors.black, 0.5)!],
                      begin: Alignment.topLeft,
                      end: Alignment.bottomRight,
                    ),
                    boxShadow: [BoxShadow(color: c.withAlpha(90), blurRadius: 14, offset: const Offset(0, 6))],
                  ),
                  child: Icon(icon, color: Colors.white, size: 34),
                ),
                if (badge != null)
                  PositionedDirectional(
                    top: -6,
                    end: -6,
                    child: Container(
                      padding: const EdgeInsets.symmetric(horizontal: 6, vertical: 2),
                      decoration: BoxDecoration(color: Colors.red, borderRadius: BorderRadius.circular(10)),
                      child: Text(badge!, style: const TextStyle(color: Colors.white, fontSize: 11, fontWeight: FontWeight.bold)),
                    ),
                  ),
              ],
            ),
            const SizedBox(height: 8),
            Text(label, textAlign: TextAlign.center, maxLines: 2, style: const TextStyle(fontSize: 12.5)),
          ],
        ),
      ),
    );
  }
}

Widget moduleGrid(List<ModuleTile> tiles) {
  return LayoutBuilder(
    builder: (c, cons) {
      final cols = (cons.maxWidth / 110).floor().clamp(3, 9);
      final w = (cons.maxWidth - 12 * (cols - 1)) / cols;
      return Wrap(
        spacing: 12,
        runSpacing: 14,
        alignment: WrapAlignment.center,
        children: [for (final t in tiles) SizedBox(width: w, child: t)],
      );
    },
  );
}

class PageList extends StatefulWidget {
  final List<Widget> children;
  final EdgeInsetsGeometry? padding;
  const PageList({super.key, required this.children, this.padding});
  @override
  State<PageList> createState() => _PageListState();
}

class _PageListState extends State<PageList> {
  final c = ScrollController();

  @override
  void dispose() {
    c.dispose();
    super.dispose();
  }

  void _go(bool top) {
    if (!c.hasClients) return;
    final p = c.position;
    c.animateTo(
      top ? p.minScrollExtent : p.maxScrollExtent,
      duration: const Duration(milliseconds: 350),
      curve: Curves.easeOut,
    );
  }

  Widget _btn(IconData icon, bool top) => Material(
        color: Colors.black54,
        shape: const CircleBorder(),
        child: InkWell(
          customBorder: const CircleBorder(),
          onTap: () => _go(top),
          child: Padding(
            padding: const EdgeInsets.all(6),
            child: Icon(icon, size: 22, color: Colors.white),
          ),
        ),
      );

  @override
  Widget build(BuildContext context) {
    return Stack(
      children: [
        ListView(controller: c, padding: widget.padding, children: widget.children),
        Positioned(
          right: 8,
          bottom: 14,
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              _btn(Icons.keyboard_arrow_up, true),
              const SizedBox(height: 6),
              _btn(Icons.keyboard_arrow_down, false),
            ],
          ),
        ),
      ],
    );
  }
}

Widget tf(String label, TextEditingController c,
    {TextInputType type = const TextInputType.numberWithOptions(decimal: true),
    VoidCallback? onChanged,
    bool obscure = false,
    ValueChanged<String>? onSubmit,
    bool autofocus = false,
    FocusNode? focus}) {
  return Padding(
    padding: const EdgeInsets.only(bottom: 12),
    child: TextField(
      controller: c,
      keyboardType: type,
      obscureText: obscure,
      autofocus: autofocus,
      focusNode: focus,
      decoration: InputDecoration(label: Text(label), border: const OutlineInputBorder()),
      onChanged: (_) => onChanged?.call(),
      onSubmitted: onSubmit,
    ),
  );
}

const TextInputType kText = TextInputType.text;
const TextInputType kPhone = TextInputType.phone;

Widget emptyNote([String t = 'لا يوجد بيانات']) => Center(child: Padding(padding: const EdgeInsets.all(24), child: Text(t)));

void toast(BuildContext context, String s) =>
    ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(s)));

Future<bool> confirmDialog(BuildContext context, String msg) async {
  final r = await showDialog<bool>(
    context: context,
    builder: (ctx) => AlertDialog(
      content: Text(msg),
      actions: [
        TextButton(onPressed: () => Navigator.pop(ctx, false), child: const Text('إلغاء')),
        FilledButton(onPressed: () => Navigator.pop(ctx, true), child: const Text('تأكيد')),
      ],
    ),
  );
  return r ?? false;
}

Future<double?> askNumber(BuildContext context, String title, {String label = 'القيمة', double? max, String initial = ''}) {
  final c = TextEditingController(text: initial);
  return showDialog<double>(
    context: context,
    builder: (ctx) => AlertDialog(
      title: Text(title),
      content: TextField(
        controller: c,
        autofocus: true,
        keyboardType: const TextInputType.numberWithOptions(decimal: true),
        decoration: InputDecoration(label: Text(label), border: const OutlineInputBorder()),
        onSubmitted: (_) {
          final v = parseNum(c);
          if (v == null || v < 0) return;
          if (max != null && v > max + 0.005) return;
          Navigator.pop(ctx, v);
        },
      ),
      actions: [
        TextButton(onPressed: () => Navigator.pop(ctx), child: const Text('إلغاء')),
        FilledButton(
          onPressed: () {
            final v = parseNum(c);
            if (v == null || v < 0) return;
            if (max != null && v > max + 0.005) return;
            Navigator.pop(ctx, v);
          },
          child: const Text('تأكيد'),
        ),
      ],
    ),
  );
}

Future<String?> askText(BuildContext context, String title, {String label = 'النص', String initial = '', bool secret = false}) {
  final c = TextEditingController(text: initial);
  return showDialog<String>(
    context: context,
    builder: (ctx) => AlertDialog(
      title: Text(title),
      content: TextField(
        controller: c,
        autofocus: true,
        obscureText: secret,
        keyboardType: secret ? TextInputType.number : TextInputType.text,
        decoration: InputDecoration(label: Text(label), border: const OutlineInputBorder()),
        onSubmitted: (_) => Navigator.pop(ctx, c.text.trim()),
      ),
      actions: [
        TextButton(onPressed: () => Navigator.pop(ctx), child: const Text('إلغاء')),
        FilledButton(onPressed: () => Navigator.pop(ctx, c.text.trim()), child: const Text('تأكيد')),
      ],
    ),
  );
}

/// قائمة بتتحدث لحظياً: بتعرض دايرة تحميل لحد ما البيانات توصل
class Live extends StatelessWidget {
  final Stream<List<Map<String, dynamic>>> stream;
  final Widget Function(BuildContext, List<Map<String, dynamic>>) builder;
  const Live({super.key, required this.stream, required this.builder});

  @override
  Widget build(BuildContext context) {
    return StreamBuilder<List<Map<String, dynamic>>>(
      stream: stream,
      builder: (context, s) {
        if (s.hasError) return Center(child: Padding(padding: const EdgeInsets.all(16), child: Text('خطأ في القراءة: ${s.error}')));
        if (!s.hasData) return const Center(child: CircularProgressIndicator());
        return builder(context, s.data!);
      },
    );
  }
}

/// اختيار فترة (اليوم / أسبوع / شهر / سنة / مخصص)
class RangeBar extends StatelessWidget {
  final String period;
  final DateTimeRange? range;
  final void Function(String period, DateTimeRange? range) onChanged;
  const RangeBar({super.key, required this.period, required this.range, required this.onChanged});

  Future<void> _pick(BuildContext context, String v) async {
    if (v != 'custom') {
      onChanged(v, null);
      return;
    }
    final r = await showDateRangePicker(
      context: context,
      firstDate: DateTime(2020),
      lastDate: DateTime(2100),
      initialDateRange: range,
    );
    if (r != null) onChanged('custom', r);
  }

  @override
  Widget build(BuildContext context) {
    return Wrap(
      spacing: 8,
      runSpacing: 4,
      children: [
        for (final e in const [
          ('today', 'اليوم'),
          ('week', 'آخر 7 أيام'),
          ('month', 'الشهر'),
          ('year', 'السنة'),
          ('custom', 'فترة محددة'),
        ])
          ChoiceChip(
            label: Text(e.$2),
            selected: period == e.$1,
            onSelected: (_) => _pick(context, e.$1),
          ),
      ],
    );
  }
}

(DateTime, DateTime) boundsOf(String period, DateTimeRange? range) {
  final now = DateTime.now();
  final today = dayStart(now);
  switch (period) {
    case 'week':
      return (today.subtract(const Duration(days: 6)), today.add(const Duration(days: 1)));
    case 'month':
      return (DateTime(now.year, now.month, 1), DateTime(now.year, now.month + 1, 1));
    case 'year':
      return (DateTime(now.year, 1, 1), DateTime(now.year + 1, 1, 1));
    case 'custom':
      final r = range;
      if (r != null) {
        return (dayStart(r.start), dayStart(r.end).add(const Duration(days: 1)));
      }
      return (today, today.add(const Duration(days: 1)));
    default:
      return (today, today.add(const Duration(days: 1)));
  }
}

Query<Map<String, dynamic>> rangeQuery(String coll, (DateTime, DateTime) b, [String field = 'ts']) =>
    Store.col(coll)
        .where(field, isGreaterThanOrEqualTo: Timestamp.fromDate(b.$1))
        .where(field, isLessThan: Timestamp.fromDate(b.$2));

// ======================= الطباعة =======================

Future<void> printPng(Uint8List png, PdfPageFormat fmt, String name) async {
  final doc = pw.Document();
  final image = pw.MemoryImage(png);
  doc.addPage(
    pw.Page(
      pageFormat: fmt,
      margin: const pw.EdgeInsets.all(0),
      build: (_) => pw.Align(
        alignment: pw.Alignment.topCenter,
        child: pw.Image(image, fit: pw.BoxFit.fill),
      ),
    ),
  );
  await Printing.layoutPdf(onLayout: (_) async => doc.save(), name: name, format: fmt);
}

/// طباعة صورة طويلة على ورق A4/A5 مقسّمة على صفحات
Future<void> printPngPages(ui.Image full, PdfPageFormat fmt, String name) async {
  final doc = pw.Document();
  final printW = fmt.width - 48;
  final printH = fmt.height - 48;
  final sliceH = (full.width * (printH - 6) / printW).floor();
  var y = 0;
  while (y < full.height) {
    final h = math.min(sliceH, full.height - y);
    final rec = ui.PictureRecorder();
    final canvas = Canvas(rec);
    canvas.drawImageRect(
      full,
      Rect.fromLTWH(0, y.toDouble(), full.width.toDouble(), h.toDouble()),
      Rect.fromLTWH(0, 0, full.width.toDouble(), h.toDouble()),
      Paint(),
    );
    final part = await rec.endRecording().toImage(full.width, h);
    final bd = await part.toByteData(format: ui.ImageByteFormat.png);
    if (bd == null) return;
    final image = pw.MemoryImage(bd.buffer.asUint8List());
    doc.addPage(
      pw.Page(
        pageFormat: fmt,
        margin: const pw.EdgeInsets.all(24),
        build: (_) => pw.Align(
          alignment: pw.Alignment.topCenter,
          child: pw.Image(image, fit: pw.BoxFit.fitWidth),
        ),
      ),
    );
    y += h;
  }
  await Printing.layoutPdf(onLayout: (_) async => doc.save(), name: name, format: fmt);
}

double paperWidth(String paper) {
  switch (paper) {
    case '58':
      return 232.0;
    case '80':
      return 320.0;
    case 'A5':
      return 480.0;
    default:
      return 620.0;
  }
}

Future<void> printBoundary(GlobalKey key, String paper, String name) async {
  final b = key.currentContext?.findRenderObject() as RenderRepaintBoundary?;
  if (b == null) return;
  final ratio = math.min(3.0, 8000 / b.size.height);
  final image = await b.toImage(pixelRatio: ratio);
  final roll = paper == '58' || paper == '80';
  if (roll) {
    final bd = await image.toByteData(format: ui.ImageByteFormat.png);
    if (bd == null) return;
    final wpt = (paper == '58' ? 58.0 : 80.0) * PdfPageFormat.mm;
    final fmt = PdfPageFormat(wpt, wpt * image.height / image.width, marginAll: 0);
    await printPng(bd.buffer.asUint8List(), fmt, name);
  } else {
    await printPngPages(image, paper == 'A5' ? PdfPageFormat.a5 : PdfPageFormat.a4, name);
  }
}

// ======================= التشغيل =======================

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  String? startupError;
  var shopOk = false;
  try {
    await AppSettings.loadLocal();
    await Firebase.initializeApp(options: DefaultFirebaseOptions.currentPlatform)
        .timeout(const Duration(seconds: 25));
    FirebaseFirestore.instance.settings = const Settings(
      persistenceEnabled: true,
      cacheSizeBytes: Settings.CACHE_SIZE_UNLIMITED,
    );
    final prefs = await SharedPreferences.getInstance();
    final shop = prefs.getString('shop');
    if (shop != null && shop.isNotEmpty) {
      Store.shop = shop;
      shopOk = true;
    }
  } catch (e) {
    startupError = '$e';
  }
  runApp(startupError != null ? ErrorApp(message: startupError) : App(hasShop: shopOk));
}

class ErrorApp extends StatelessWidget {
  final String message;
  const ErrorApp({super.key, required this.message});
  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      debugShowCheckedModeBanner: false,
      home: Scaffold(
        appBar: AppBar(title: const Text('Startup error')),
        body: SingleChildScrollView(
          padding: const EdgeInsets.all(16),
          child: Directionality(textDirection: TextDirection.ltr, child: SelectableText(message)),
        ),
      ),
    );
  }
}

class App extends StatelessWidget {
  final bool hasShop;
  const App({super.key, required this.hasShop});

  @override
  Widget build(BuildContext context) {
    return ValueListenableBuilder<bool>(
      valueListenable: appDark,
      builder: (context, dark, _) => MaterialApp(
        navigatorKey: navKey,
        scrollBehavior: const AppScrollBehavior(),
        title: 'Infinity Market',
        debugShowCheckedModeBanner: false,
        theme: buildTheme(false),
        darkTheme: buildTheme(true),
        themeMode: dark ? ThemeMode.dark : ThemeMode.light,
        builder: (c, child) => Directionality(
          textDirection: TextDirection.rtl,
          child: LayoutBuilder(
            builder: (ctx, cons) => cons.maxWidth > 1100
                ? Center(child: ConstrainedBox(constraints: const BoxConstraints(maxWidth: 1100), child: child!))
                : child!,
          ),
        ),
        home: hasShop ? const UserGate() : const ShopLoginScreen(),
      ),
    );
  }
}

// ======================= اسم المحل (مرة واحدة) =======================

class ShopLoginScreen extends StatefulWidget {
  const ShopLoginScreen({super.key});
  @override
  State<ShopLoginScreen> createState() => _ShopLoginScreenState();
}

class _ShopLoginScreenState extends State<ShopLoginScreen> {
  final _c = TextEditingController();

  Future<void> _save() async {
    final name = _c.text.trim().toLowerCase();
    if (name.length < 6) {
      toast(context, 'الاسم لازم يكون ٦ حروف على الأقل (يفضل طويل ومميز)');
      return;
    }
    final prefs = await SharedPreferences.getInstance();
    await prefs.setString('shop', name);
    Store.shop = name;
    if (!mounted) return;
    Navigator.pushReplacement(context, MaterialPageRoute(builder: (_) => const UserGate()));
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      body: Center(
        child: SingleChildScrollView(
          child: ConstrainedBox(
            constraints: const BoxConstraints(maxWidth: 400),
            child: Padding(
              padding: const EdgeInsets.all(24),
              child: Column(mainAxisSize: MainAxisSize.min, children: [
                const BrandLogo(size: 130),
                const SizedBox(height: 16),
                const Text('كود المحل', style: TextStyle(fontSize: 22, fontWeight: FontWeight.bold)),
                const SizedBox(height: 8),
                const Text('اكتب نفس الكود على كل الأجهزة (كاشير، موبايل، مطبخ)\nعشان البيانات تتشارك. مش هيتطلب تاني.',
                    textAlign: TextAlign.center),
                const SizedBox(height: 20),
                TextField(
                  controller: _c,
                  textDirection: TextDirection.ltr,
                  decoration: const InputDecoration(border: OutlineInputBorder(), hintText: 'مثال: elnour-market-7391'),
                  onSubmitted: (_) => _save(),
                ),
                const SizedBox(height: 16),
                SizedBox(width: double.infinity, child: FilledButton(onPressed: _save, child: const Text('دخول'))),
              ]),
            ),
          ),
        ),
      ),
    );
  }
}

// ======================= دخول المستخدم بالرقم السري =======================

class UserGate extends StatefulWidget {
  const UserGate({super.key});
  @override
  State<UserGate> createState() => _UserGateState();
}

class _UserGateState extends State<UserGate> {
  List<Map<String, dynamic>>? users;
  String? error;

  @override
  void initState() {
    super.initState();
    _load();
  }

  Future<void> _load() async {
    setState(() {
      users = null;
      error = null;
    });
    try {
      QuerySnapshot<Map<String, dynamic>> s;
      try {
        s = await Store.col('users').get().timeout(const Duration(seconds: 10));
      } catch (_) {
        s = await Store.col('users').get(const GetOptions(source: Source.cache));
      }
      AppSettings.loadRemote();
      if (!mounted) return;
      setState(() => users = Store.docsOf(s));
    } catch (e) {
      if (!mounted) return;
      setState(() => error = '$e');
    }
  }

  void _enter(Map<String, dynamic> u) {
    Session.uid = u['id'] as String;
    Session.name = ns(u['name']);
    Session.role = ns(u['role']);
    logAct('دخول', '');
    Navigator.pushReplacement(context, MaterialPageRoute(builder: (_) => const WelcomeGate(child: HomeScreen())));
  }

  Future<void> _pin(Map<String, dynamic> u) async {
    final p = await askText(context, 'الرقم السري - ${ns(u['name'])}', label: 'الرقم السري', secret: true);
    if (p == null) return;
    if (pinHash(p) != ns(u['pin'])) {
      if (mounted) toast(context, 'الرقم السري غلط');
      return;
    }
    _enter(u);
  }

  Future<void> _firstAdmin() async {
    final name = TextEditingController();
    final pin = TextEditingController();
    final pin2 = TextEditingController();
    final ok = await showDialog<bool>(
      context: context,
      barrierDismissible: false,
      builder: (c) => AlertDialog(
        title: const Text('إنشاء مدير النظام'),
        content: SingleChildScrollView(
          child: Column(mainAxisSize: MainAxisSize.min, children: [
            tf('اسمك', name, type: kText),
            tf('الرقم السري (4 أرقام أو أكتر)', pin, type: TextInputType.number, obscure: true),
            tf('أعد كتابة الرقم السري', pin2, type: TextInputType.number, obscure: true),
          ]),
        ),
        actions: [FilledButton(onPressed: () => Navigator.pop(c, true), child: const Text('إنشاء'))],
      ),
    );
    if (ok != true) return;
    if (name.text.trim().isEmpty || pin.text.trim().length < 4 || pin.text.trim() != pin2.text.trim()) {
      if (mounted) toast(context, 'تأكد من الاسم والرقم السري (4 أرقام على الأقل ومتطابق)');
      return _firstAdmin();
    }
    final ref = Store.col('users').doc();
    await ref.set({
      'name': name.text.trim(),
      'role': 'admin',
      'pin': pinHash(pin.text.trim()),
      'active': true,
      'createdAt': Timestamp.now(),
    });
    await _load();
  }

  @override
  Widget build(BuildContext context) {
    final u = users;
    return Scaffold(
      body: Center(
        child: SingleChildScrollView(
          child: ConstrainedBox(
            constraints: const BoxConstraints(maxWidth: 460),
            child: Padding(
              padding: const EdgeInsets.all(24),
              child: Column(mainAxisSize: MainAxisSize.min, children: [
                const BrandLogo(size: 110),
                const SizedBox(height: 8),
                Text(AppSettings.shopName, style: const TextStyle(fontSize: 22, fontWeight: FontWeight.bold)),
                const SizedBox(height: 16),
                if (error != null) ...[
                  Text('تعذر قراءة المستخدمين: $error'),
                  const SizedBox(height: 8),
                  FilledButton(onPressed: _load, child: const Text('إعادة المحاولة')),
                ] else if (u == null)
                  const CircularProgressIndicator()
                else if (u.isEmpty) ...[
                  const Text('أول مرة؟ ابدأ بإنشاء مدير النظام', textAlign: TextAlign.center),
                  const SizedBox(height: 12),
                  FilledButton.icon(onPressed: _firstAdmin, icon: const Icon(Icons.admin_panel_settings), label: const Text('إنشاء مدير النظام')),
                ] else ...[
                  const Text('اختار المستخدم', style: TextStyle(fontWeight: FontWeight.bold)),
                  const SizedBox(height: 8),
                  for (final x in u.where((e) => e['active'] != false))
                    Card(
                      child: ListTile(
                        leading: const CircleAvatar(child: Icon(Icons.person)),
                        title: Text(ns(x['name'])),
                        subtitle: Text(roleNames[ns(x['role'])] ?? ns(x['role'])),
                        trailing: const Icon(Icons.lock_outline),
                        onTap: () => _pin(x),
                      ),
                    ),
                  TextButton.icon(onPressed: _load, icon: const Icon(Icons.refresh), label: const Text('تحديث القائمة')),
                ],
              ]),
            ),
          ),
        ),
      ),
    );
  }
}

// ======================= صفحة الترحيب =======================

class Welcome {
  static bool shown = false;
}

const List<(IconData, String)> _features = [
  (Icons.point_of_sale, 'كاشير سريع'),
  (Icons.qr_code_scanner, 'باركود وبحث سريع'),
  (Icons.pause_circle_outline, 'تعليق الفاتورة'),
  (Icons.print, 'طباعة الفواتير'),
  (Icons.restaurant, 'إرسال للمطبخ'),
  (Icons.delivery_dining, 'التوصيل والمناطق'),
  (Icons.person_search, 'بحث العميل بالرقم'),
  (Icons.inventory_2, 'المخزن والجرد'),
  (Icons.delete_sweep, 'استوك المحذوفات'),
  (Icons.local_shipping, 'الموردين'),
  (Icons.groups, 'الموظفين'),
  (Icons.badge, 'الحضور والانصراف'),
  (Icons.payments, 'قبض العاملين'),
  (Icons.receipt_long, 'مصاريف المحل'),
  (Icons.lock_clock, 'الورديات'),
  (Icons.insights, 'تقارير وأرباح'),
  (Icons.manage_accounts, 'مستخدمين وصلاحيات'),
  (Icons.system_update, 'تحديث تلقائي'),
];

class WelcomeScreen extends StatelessWidget {
  final VoidCallback onStart;
  const WelcomeScreen({super.key, required this.onStart});

  @override
  Widget build(BuildContext context) {
    const white = TextStyle(color: Colors.white);
    return Scaffold(
      backgroundColor: const Color(0xFF0B0B0E),
      body: Container(
        decoration: const BoxDecoration(
          gradient: RadialGradient(
            center: Alignment(0, -0.75),
            radius: 1.2,
            colors: [Color(0xFF3A2E12), Color(0xFF0B0B0E)],
          ),
        ),
        child: SafeArea(
          child: Center(
            child: ConstrainedBox(
              constraints: const BoxConstraints(maxWidth: 900),
              child: PageList(
                padding: const EdgeInsets.fromLTRB(20, 40, 20, 30),
                children: [
                  Center(
                    child: TweenAnimationBuilder<double>(
                      tween: Tween(begin: 0.6, end: 1.0),
                      duration: const Duration(milliseconds: 900),
                      curve: Curves.easeOutBack,
                      builder: (c, v, child) =>
                          Opacity(opacity: v.clamp(0.0, 1.0), child: Transform.scale(scale: v, child: child)),
                      child: Container(
                        decoration: BoxDecoration(
                          shape: BoxShape.circle,
                          boxShadow: [BoxShadow(color: kGold.withAlpha(110), blurRadius: 60, spreadRadius: 6)],
                        ),
                        child: const BrandLogo(size: 180),
                      ),
                    ),
                  ),
                  const SizedBox(height: 22),
                  const Text('مرحباً بك في', textAlign: TextAlign.center, style: TextStyle(color: Colors.white70, fontSize: 16)),
                  const Text('Infinity Market',
                      textAlign: TextAlign.center,
                      style: TextStyle(color: Colors.white, fontSize: 36, fontWeight: FontWeight.bold, letterSpacing: 1.5)),
                  const SizedBox(height: 6),
                  const Text('نظام إدارة متكامل للسوبر ماركت',
                      textAlign: TextAlign.center, style: TextStyle(color: Colors.white70, fontSize: 15)),
                  const SizedBox(height: 28),
                  LayoutBuilder(
                    builder: (c, cons) {
                      final cols = (cons.maxWidth / 130).floor().clamp(2, 6);
                      final w = (cons.maxWidth - 12 * (cols - 1)) / cols;
                      return Wrap(
                        spacing: 12,
                        runSpacing: 12,
                        alignment: WrapAlignment.center,
                        children: [
                          for (var i = 0; i < _features.length; i++)
                            TweenAnimationBuilder<double>(
                              tween: Tween(begin: 0.0, end: 1.0),
                              duration: Duration(milliseconds: 500 + i * 60),
                              builder: (c, v, child) => Opacity(
                                opacity: v,
                                child: Transform.translate(offset: Offset(0, 24 * (1 - v)), child: child),
                              ),
                              child: Container(
                                width: w,
                                padding: const EdgeInsets.symmetric(vertical: 14, horizontal: 6),
                                decoration: BoxDecoration(
                                  color: Colors.white.withAlpha(14),
                                  borderRadius: BorderRadius.circular(16),
                                  border: Border.all(color: kGold.withAlpha(90)),
                                ),
                                child: Column(
                                  mainAxisSize: MainAxisSize.min,
                                  children: [
                                    Icon(_features[i].$1, color: kGold, size: 30),
                                    const SizedBox(height: 8),
                                    Text(_features[i].$2,
                                        textAlign: TextAlign.center, style: white.copyWith(fontSize: 12.5)),
                                  ],
                                ),
                              ),
                            ),
                        ],
                      );
                    },
                  ),
                  const SizedBox(height: 30),
                  Center(
                    child: FilledButton.icon(
                      style: FilledButton.styleFrom(
                        backgroundColor: kGold,
                        foregroundColor: Colors.black,
                        padding: const EdgeInsets.symmetric(horizontal: 36, vertical: 14),
                      ),
                      onPressed: onStart,
                      icon: const Icon(Icons.rocket_launch),
                      label: const Text('ابدأ', style: TextStyle(fontSize: 18)),
                    ),
                  ),
                ],
              ),
            ),
          ),
        ),
      ),
    );
  }
}

class WelcomeGate extends StatefulWidget {
  final Widget child;
  const WelcomeGate({super.key, required this.child});
  @override
  State<WelcomeGate> createState() => _WelcomeGateState();
}

class _WelcomeGateState extends State<WelcomeGate> {
  bool show = !Welcome.shown;
  @override
  Widget build(BuildContext context) {
    if (!show) return widget.child;
    return WelcomeScreen(onStart: () {
      Welcome.shown = true;
      setState(() => show = false);
    });
  }
}

// ======================= الشاشة الرئيسية =======================

class Mod {
  final IconData icon;
  final String label;
  final Set<String> roles;
  final Widget Function() page;
  final String? badge;
  const Mod(this.icon, this.label, this.roles, this.page, [this.badge]);
}

bool _isLow(Map<String, dynamic> p) => p['active'] != false && nd(p['minQty']) > 0 && nd(p['qty']) <= nd(p['minQty']);
bool _isExpiring(Map<String, dynamic> p, [int days = 30]) {
  final e = p['expiry'];
  if (e is! Timestamp || p['active'] == false) return false;
  return e.toDate().isBefore(DateTime.now().add(Duration(days: days)));
}

class HomeScreen extends StatefulWidget {
  const HomeScreen({super.key});
  @override
  State<HomeScreen> createState() => _HomeScreenState();
}

class _HomeScreenState extends State<HomeScreen> {
  late final Stream<List<Map<String, dynamic>>> _today =
      Store.watch('home_sales_${dayStart(DateTime.now()).millisecondsSinceEpoch}', rangeQuery('sales', boundsOf('today', null)), serverSeconds: 30);
  late final Stream<List<Map<String, dynamic>>> _deliv = Store.watch(
      'home_deliveries', Store.col('deliveries').where('status', whereIn: ['new', 'preparing', 'out']),
      serverSeconds: 30);

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (mounted) Updater.check();
    });
  }

  Widget _stat(IconData icon, String title, String value, {Color? color, VoidCallback? onTap}) {
    return SizedBox(
      width: 160,
      child: Card(
        child: InkWell(
          onTap: onTap,
          child: Padding(
            padding: const EdgeInsets.all(12),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Icon(icon, color: color ?? kGold),
                const SizedBox(height: 6),
                Text(value, style: const TextStyle(fontSize: 20, fontWeight: FontWeight.bold)),
                Text(title, style: const TextStyle(fontSize: 12)),
              ],
            ),
          ),
        ),
      ),
    );
  }

  void _go(Widget w) => Navigator.push(context, MaterialPageRoute(builder: (_) => w));

  @override
  Widget build(BuildContext context) {
    final mods = <Mod>[
      Mod(Icons.point_of_sale, 'الكاشير', {'manager', 'cashier'}, () => const PosScreen()),
      Mod(Icons.receipt_long, 'الفواتير', {'manager', 'cashier'}, () => const InvoicesScreen()),
      Mod(Icons.restaurant, 'المطبخ', {'manager', 'cashier', 'kitchen'}, () => const KitchenScreen()),
      Mod(Icons.delivery_dining, 'التوصيل', {'manager', 'cashier', 'driver'}, () => const DeliveriesScreen()),
      Mod(Icons.map, 'المناطق', {'manager'}, () => const AreasScreen()),
      Mod(Icons.person_search, 'العملاء', {'manager', 'cashier'}, () => const CustomersScreen()),
      Mod(Icons.inventory_2, 'المخزن', {'manager', 'warehouse'}, () => const ProductsScreen()),
      Mod(Icons.fact_check, 'الجرد', {'manager', 'warehouse'}, () => const StocktakeScreen()),
      Mod(Icons.delete_sweep, 'استوك', {'manager', 'warehouse'}, () => const DeletedStockScreen()),
      Mod(Icons.local_shipping, 'الموردين', {'manager', 'warehouse'}, () => const SuppliersScreen()),
      Mod(Icons.groups, 'الموظفين', {'manager'}, () => const EmployeesScreen()),
      Mod(Icons.badge, 'الحضور والانصراف', {'manager', 'cashier'}, () => const AttendanceScreen()),
      Mod(Icons.payments, 'قبض العاملين', {'manager'}, () => const PayrollScreen()),
      Mod(Icons.receipt, 'مصاريف المحل', {'manager', 'cashier'}, () => const ExpensesScreen()),
      Mod(Icons.lock_clock, 'الوردية', {'manager', 'cashier'}, () => const ShiftScreen()),
      Mod(Icons.insights, 'التقارير', {'manager'}, () => const ReportsScreen()),
      Mod(Icons.manage_accounts, 'المستخدمين', {}, () => const UsersScreen()),
      Mod(Icons.history, 'سجل النشاط', {}, () => const ActivityScreen()),
      Mod(Icons.settings, 'الإعدادات', {'manager'}, () => const SettingsScreen()),
      Mod(Icons.info_outline, 'عن النظام', {'manager', 'cashier', 'warehouse', 'kitchen', 'driver'}, () => WelcomeScreen(onStart: () => Navigator.pop(context))),
    ];
    final allowed = [for (final m in mods) if (Session.can(m.roles)) m];
    return Scaffold(
      appBar: AppBar(
        title: Row(mainAxisSize: MainAxisSize.min, children: [
          const BrandLogo(size: 32),
          const SizedBox(width: 8),
          Text(AppSettings.shopName),
        ]),
        actions: [
          IconButton(
            tooltip: 'الوضع الغامق / الفاتح',
            icon: const Icon(Icons.brightness_6),
            onPressed: () {
              appDark.value = !appDark.value;
              AppSettings.saveLocal();
            },
          ),
          IconButton(
            tooltip: 'تبديل المستخدم',
            icon: const Icon(Icons.logout),
            onPressed: () {
              logAct('خروج', '');
              Session.clear();
              Navigator.pushAndRemoveUntil(context, MaterialPageRoute(builder: (_) => const UserGate()), (r) => false);
            },
          ),
        ],
      ),
      body: Center(
        child: ConstrainedBox(
          constraints: const BoxConstraints(maxWidth: 980),
          child: PageList(
            padding: const EdgeInsets.all(16),
            children: [
              Padding(
                padding: const EdgeInsets.only(bottom: 12),
                child: Text('أهلاً ${Session.name}  (${roleNames[Session.role] ?? Session.role})',
                    style: const TextStyle(fontSize: 16, fontWeight: FontWeight.bold)),
              ),
              if (Session.can({'manager', 'cashier'}))
                Live(
                  stream: _today,
                  builder: (context, sales) {
                    final valid = sales.where((s) => s['returned'] != true && s['canceled'] != true).toList();
                    final total = valid.fold<double>(0, (a, s) => a + nd(s['total']));
                    return Wrap(
                      spacing: 8,
                      runSpacing: 8,
                      children: [
                        _stat(Icons.attach_money, 'مبيعات اليوم', money(total)),
                        _stat(Icons.receipt_long, 'فواتير اليوم', '${valid.length}',
                            onTap: () => _go(const InvoicesScreen())),
                        Live(
                          stream: _deliv,
                          builder: (c, d) => _stat(Icons.delivery_dining, 'توصيل شغال', '${d.length}',
                              color: d.isEmpty ? null : Colors.orange, onTap: () => _go(const DeliveriesScreen())),
                        ),
                      ],
                    );
                  },
                ),
              if (Session.can({'manager', 'warehouse'}))
                Live(
                  stream: Store.products,
                  builder: (context, ps) {
                    final low = ps.where(_isLow).length;
                    final exp = ps.where((p) => _isExpiring(p)).length;
                    return Padding(
                      padding: const EdgeInsets.only(top: 8),
                      child: Wrap(
                        spacing: 8,
                        runSpacing: 8,
                        children: [
                          _stat(Icons.warning_amber, 'ناقص في المخزن', '$low',
                              color: low == 0 ? null : Colors.red, onTap: () => _go(const ProductsScreen(filter: 'low'))),
                          _stat(Icons.event_busy, 'قرب ينتهي (30 يوم)', '$exp',
                              color: exp == 0 ? null : Colors.red, onTap: () => _go(const ProductsScreen(filter: 'expiring'))),
                        ],
                      ),
                    );
                  },
                ),
              const SizedBox(height: 16),
              const Text('الأقسام', style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold)),
              const SizedBox(height: 10),
              moduleGrid([for (final m in allowed) ModuleTile(icon: m.icon, label: m.label, onTap: () => _go(m.page()))]),
              const SizedBox(height: 40),
            ],
          ),
        ),
      ),
    );
  }
}

// ======================= المستخدمين =======================

class UsersScreen extends StatelessWidget {
  const UsersScreen({super.key});

  Future<void> _edit(BuildContext context, Map<String, dynamic>? u, int adminCount) async {
    final name = TextEditingController(text: ns(u?['name']));
    final pin = TextEditingController();
    var role = ns(u?['role']).isEmpty ? 'cashier' : ns(u?['role']);
    var active = u?['active'] != false;
    final ok = await showDialog<bool>(
      context: context,
      builder: (c) => StatefulBuilder(
        builder: (c, setS) => AlertDialog(
          title: Text(u == null ? 'إضافة مستخدم' : 'تعديل مستخدم'),
          content: SingleChildScrollView(
            child: Column(mainAxisSize: MainAxisSize.min, children: [
              tf('الاسم', name, type: kText),
              DropdownButtonFormField<String>(
                value: role,
                decoration: const InputDecoration(label: Text('الصلاحية'), border: OutlineInputBorder()),
                items: [for (final e in roleNames.entries) DropdownMenuItem(value: e.key, child: Text(e.value))],
                onChanged: (v) => setS(() => role = v ?? 'cashier'),
              ),
              const SizedBox(height: 12),
              tf(u == null ? 'الرقم السري' : 'رقم سري جديد (سيبه فاضي لو مش عايز تغيّره)', pin,
                  type: TextInputType.number, obscure: true),
              SwitchListTile(title: const Text('شغال'), value: active, onChanged: (v) => setS(() => active = v)),
            ]),
          ),
          actions: [
            TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('إلغاء')),
            FilledButton(onPressed: () => Navigator.pop(c, true), child: const Text('حفظ')),
          ],
        ),
      ),
    );
    if (ok != true) return;
    if (name.text.trim().isEmpty) return;
    if (u == null && pin.text.trim().length < 4) {
      if (context.mounted) toast(context, 'الرقم السري 4 أرقام على الأقل');
      return;
    }
    final wasAdmin = ns(u?['role']) == 'admin' && u?['active'] != false;
    if (wasAdmin && (role != 'admin' || !active) && adminCount <= 1) {
      if (context.mounted) toast(context, 'لازم يفضل مدير نظام واحد على الأقل');
      return;
    }
    final data = <String, dynamic>{'name': name.text.trim(), 'role': role, 'active': active};
    if (pin.text.trim().isNotEmpty) data['pin'] = pinHash(pin.text.trim());
    if (u == null) {
      data['createdAt'] = Timestamp.now();
      Store.col('users').doc().set(data);
    } else {
      Store.col('users').doc(u['id'] as String).set(data, SetOptions(merge: true));
    }
    logAct(u == null ? 'إضافة مستخدم' : 'تعديل مستخدم', name.text.trim());
    liveRefreshSoon();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('المستخدمين')),
      floatingActionButton: FloatingActionButton.extended(
        onPressed: () => _edit(context, null, 0),
        icon: const Icon(Icons.person_add),
        label: const Text('مستخدم جديد'),
      ),
      body: Live(
        stream: Store.users,
        builder: (context, us) {
          final admins = us.where((x) => ns(x['role']) == 'admin' && x['active'] != false).length;
          if (us.isEmpty) return emptyNote('لا يوجد مستخدمين');
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              for (final x in us)
                Card(
                  child: ListTile(
                    leading: const CircleAvatar(child: Icon(Icons.person)),
                    title: Text(ns(x['name'])),
                    subtitle: Text('${roleNames[ns(x['role'])] ?? ns(x['role'])}${x['active'] == false ? '  (موقوف)' : ''}'),
                    trailing: const Icon(Icons.edit),
                    onTap: () => _edit(context, x, admins),
                  ),
                ),
              const SizedBox(height: 60),
            ],
          );
        },
      ),
    );
  }
}

// ======================= سجل النشاط =======================

class ActivityScreen extends StatefulWidget {
  const ActivityScreen({super.key});
  @override
  State<ActivityScreen> createState() => _ActivityScreenState();
}

class _ActivityScreenState extends State<ActivityScreen> {
  late final Stream<List<Map<String, dynamic>>> _s =
      Store.watch('activity', Store.col('activity').orderBy('ts', descending: true).limit(200), serverSeconds: 30);

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('سجل النشاط')),
      body: Live(
        stream: _s,
        builder: (context, rows) {
          if (rows.isEmpty) return emptyNote('لا يوجد نشاط');
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              for (final r in rows)
                Card(
                  child: ListTile(
                    dense: true,
                    title: Text('${ns(r['what'])}  ${ns(r['detail'])}'),
                    subtitle: Text('${ns(r['by'])} (${roleNames[ns(r['role'])] ?? ns(r['role'])})  |  ${fmtTs(r['ts'])}'),
                  ),
                ),
            ],
          );
        },
      ),
    );
  }
}

// ======================= الإعدادات =======================

class SettingsScreen extends StatefulWidget {
  const SettingsScreen({super.key});
  @override
  State<SettingsScreen> createState() => _SettingsScreenState();
}

class _SettingsScreenState extends State<SettingsScreen> {
  final shop = TextEditingController(text: AppSettings.shopName);
  final phone = TextEditingController(text: AppSettings.phone);
  final address = TextEditingController(text: AppSettings.address);
  final footer = TextEditingController(text: AppSettings.footer);
  final vat = TextEditingController(text: AppSettings.vat == 0 ? '' : '${AppSettings.vat}');
  final cur = TextEditingController(text: AppSettings.currency);
  String paper = AppSettings.paper;
  bool autoPrint = AppSettings.autoPrint;

  Future<void> _save() async {
    AppSettings.shopName = shop.text.trim().isEmpty ? AppSettings.shopName : shop.text.trim();
    AppSettings.phone = phone.text.trim();
    AppSettings.address = address.text.trim();
    AppSettings.footer = footer.text.trim();
    AppSettings.vat = parseNum(vat) ?? 0;
    AppSettings.currency = cur.text.trim().isEmpty ? 'ج.م' : cur.text.trim();
    AppSettings.paper = paper;
    AppSettings.autoPrint = autoPrint;
    await AppSettings.saveLocal();
    AppSettings.saveRemote();
    logAct('تعديل الإعدادات', '');
    if (!mounted) return;
    toast(context, 'تم الحفظ');
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('الإعدادات')),
      body: PageList(
        padding: const EdgeInsets.all(16),
        children: [
          tf('اسم المحل', shop, type: kText),
          tf('رقم تليفون المحل', phone, type: kPhone),
          tf('عنوان المحل', address, type: kText),
          tf('نص أسفل الفاتورة', footer, type: kText),
          tf('نسبة الضريبة % (سيبها فاضية لو مفيش)', vat),
          tf('العملة', cur, type: kText),
          DropdownButtonFormField<String>(
            value: paper,
            decoration: const InputDecoration(label: Text('مقاس ورق الطباعة (على الجهاز ده)'), border: OutlineInputBorder()),
            items: const [
              DropdownMenuItem(value: '58', child: Text('58 mm')),
              DropdownMenuItem(value: '80', child: Text('80 mm')),
              DropdownMenuItem(value: 'A5', child: Text('A5')),
              DropdownMenuItem(value: 'A4', child: Text('A4')),
            ],
            onChanged: (v) => setState(() => paper = v ?? '80'),
          ),
          SwitchListTile(
            title: const Text('اطبع الفاتورة تلقائياً بعد الحفظ'),
            value: autoPrint,
            onChanged: (v) => setState(() => autoPrint = v),
          ),
          const SizedBox(height: 8),
          FilledButton(
            onPressed: _save,
            child: const Padding(padding: EdgeInsets.all(12), child: Text('حفظ')),
          ),
          const Divider(height: 36),
          OutlinedButton.icon(
            onPressed: () => Updater.check(manual: true),
            icon: const Icon(Icons.system_update),
            label: const Text('فحص التحديث الآن'),
          ),
          const SizedBox(height: 8),
          Center(child: Text('رقم النسخة: $kBuild')),
          Center(child: Text('كود المحل: ${Store.shop}', textDirection: TextDirection.ltr)),
        ],
      ),
    );
  }
}

// ======================= التحديث التلقائي =======================

class Updater {
  static bool checking = false;

  static void _toast(String s) {
    final c = navKey.currentContext;
    if (c != null) ScaffoldMessenger.of(c).showSnackBar(SnackBar(content: Text(s)));
  }

  static Future<File?> _download(String url, String path) async {
    final client = HttpClient()..connectionTimeout = const Duration(seconds: 15);
    final req = await client.getUrl(Uri.parse(url));
    req.headers.set('User-Agent', 'infinity-market');
    final res = await req.close();
    if (res.statusCode != 200) return null;
    final f = File(path);
    await res.pipe(f.openWrite());
    return f;
  }

  static Future<void> check({bool manual = false}) async {
    if (checking) return;
    checking = true;
    try {
      final client = HttpClient()..connectionTimeout = const Duration(seconds: 8);
      final req = await client.getUrl(Uri.parse('https://api.github.com/repos/$kRepo/releases/tags/latest'));
      req.headers.set('User-Agent', 'infinity-market');
      req.headers.set('Accept', 'application/vnd.github+json');
      final res = await req.close();
      if (res.statusCode != 200) {
        if (manual) _toast('تعذر فحص التحديث');
        return;
      }
      final body = await res.transform(utf8.decoder).join();
      final j = jsonDecode(body) as Map<String, dynamic>;
      final remote = int.tryParse(RegExp(r'\d+').firstMatch('${j['name']}')?.group(0) ?? '') ?? 0;
      if (remote <= kBuild) {
        if (manual) _toast('أنت على آخر نسخة');
        return;
      }
      final assets = ((j['assets'] ?? []) as List).cast<Map<String, dynamic>>();
      String? urlOf(String name) {
        for (final a in assets) {
          if (a['name'] == name) return a['browser_download_url'] as String?;
        }
        return null;
      }

      if (Platform.isWindows) {
        final u = urlOf('Market-Setup.exe');
        if (u != null) await _windows(u);
      } else if (Platform.isAndroid) {
        final u = urlOf('Market-Android.apk');
        if (u != null) await _android(u);
      }
    } catch (_) {
      if (manual) _toast('تعذر فحص التحديث');
    } finally {
      checking = false;
    }
  }

  static Future<void> _windows(String url) async {
    final ctx = navKey.currentContext;
    if (ctx == null) return;
    showDialog<void>(
      context: ctx,
      barrierDismissible: false,
      builder: (_) => const AlertDialog(
        content: Row(
          children: [
            CircularProgressIndicator(),
            SizedBox(width: 16),
            Expanded(child: Text('جاري تحديث البرنامج... لا تغلقه')),
          ],
        ),
      ),
    );
    final path = '${Directory.systemTemp.path}${Platform.pathSeparator}Market-Setup.exe';
    File? f;
    try {
      f = await _download(url, path);
    } catch (_) {}
    if (f == null || await f.length() < 1000000) {
      navKey.currentState?.pop();
      return;
    }
    await Process.start(
      'cmd',
      ['/c', 'ping -n 3 127.0.0.1 >nul & "$path" /VERYSILENT /SUPPRESSMSGBOXES /NORESTART'],
      mode: ProcessStartMode.detached,
    );
    exit(0);
  }

  static Future<void> _android(String url) async {
    final ctx = navKey.currentContext;
    if (ctx == null) return;
    final go = await showDialog<bool>(
      context: ctx,
      builder: (c) => AlertDialog(
        title: const Text('تحديث جديد متاح'),
        actions: [
          TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('لاحقاً')),
          FilledButton(onPressed: () => Navigator.pop(c, true), child: const Text('تحديث الآن')),
        ],
      ),
    );
    if (go == true) await launchUrl(Uri.parse(url), mode: LaunchMode.externalApplication);
  }
}

// ======================= المخزن =======================

class ScanScreen extends StatefulWidget {
  const ScanScreen({super.key});
  @override
  State<ScanScreen> createState() => _ScanScreenState();
}

class _ScanScreenState extends State<ScanScreen> {
  bool done = false;
  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('امسح الباركود')),
      body: MobileScanner(
        onDetect: (capture) {
          if (done) return;
          for (final b in capture.barcodes) {
            final v = b.rawValue;
            if (v != null && v.isNotEmpty) {
              done = true;
              Navigator.pop(context, v);
              return;
            }
          }
        },
      ),
    );
  }
}

bool get canScan => Platform.isAndroid || Platform.isIOS;

Future<String?> scanBarcode(BuildContext context) =>
    Navigator.push<String>(context, MaterialPageRoute(builder: (_) => const ScanScreen()));

String genBarcode() {
  final r = math.Random();
  return '2${List.generate(11, (_) => r.nextInt(10)).join()}';
}

class ProductsScreen extends StatefulWidget {
  final String filter;
  const ProductsScreen({super.key, this.filter = 'all'});
  @override
  State<ProductsScreen> createState() => _ProductsScreenState();
}

class _ProductsScreenState extends State<ProductsScreen> {
  final search = TextEditingController();
  late String filter = widget.filter;
  String category = '';

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('المخزن')),
      floatingActionButton: FloatingActionButton.extended(
        onPressed: () => Navigator.push(context, MaterialPageRoute(builder: (_) => const ProductEditScreen())),
        icon: const Icon(Icons.add),
        label: const Text('منتج جديد'),
      ),
      body: Live(
        stream: Store.products,
        builder: (context, all) {
          final cats = <String>{for (final p in all) if (ns(p['category']).isNotEmpty) ns(p['category'])}.toList()..sort();
          final q = search.text.trim().toLowerCase();
          final list = all.where((p) {
            if (filter == 'low' && !_isLow(p)) return false;
            if (filter == 'expiring' && !_isExpiring(p)) return false;
            if (filter == 'inactive' && p['active'] != false) return false;
            if (filter != 'inactive' && p['active'] == false) return false;
            if (category.isNotEmpty && ns(p['category']) != category) return false;
            if (q.isNotEmpty && !(ns(p['name']).toLowerCase().contains(q) || ns(p['barcode']).contains(q))) return false;
            return true;
          }).toList()
            ..sort((a, b) => ns(a['name']).compareTo(ns(b['name'])));
          final value = list.fold<double>(0, (s, p) => s + nd(p['qty']) * nd(p['cost']));
          return Column(
            children: [
              Padding(
                padding: const EdgeInsets.fromLTRB(12, 12, 12, 4),
                child: Column(
                  children: [
                    TextField(
                      controller: search,
                      decoration: const InputDecoration(
                        prefixIcon: Icon(Icons.search),
                        hintText: 'ابحث بالاسم أو الباركود',
                        border: OutlineInputBorder(),
                      ),
                      onChanged: (_) => setState(() {}),
                    ),
                    const SizedBox(height: 8),
                    Align(
                      alignment: AlignmentDirectional.centerStart,
                      child: Wrap(
                        spacing: 8,
                        runSpacing: 4,
                        children: [
                          for (final e in const [
                            ('all', 'الكل'),
                            ('low', 'ناقص'),
                            ('expiring', 'قرب ينتهي'),
                            ('inactive', 'موقوف'),
                          ])
                            ChoiceChip(
                              label: Text(e.$2),
                              selected: filter == e.$1,
                              onSelected: (_) => setState(() => filter = e.$1),
                            ),
                          if (cats.isNotEmpty)
                            DropdownButton<String>(
                              value: cats.contains(category) ? category : '',
                              items: [
                                const DropdownMenuItem(value: '', child: Text('كل الفئات')),
                                for (final c in cats) DropdownMenuItem(value: c, child: Text(c)),
                              ],
                              onChanged: (v) => setState(() => category = v ?? ''),
                            ),
                        ],
                      ),
                    ),
                    Align(
                      alignment: AlignmentDirectional.centerStart,
                      child: Padding(
                        padding: const EdgeInsets.symmetric(vertical: 4),
                        child: Text('${list.length} منتج  |  قيمة المخزون بالتكلفة: ${money(value)}',
                            style: const TextStyle(fontSize: 12)),
                      ),
                    ),
                  ],
                ),
              ),
              Expanded(
                child: list.isEmpty
                    ? emptyNote('لا يوجد منتجات')
                    : ListView.builder(
                        padding: const EdgeInsets.fromLTRB(12, 0, 12, 90),
                        itemCount: list.length,
                        itemBuilder: (c, i) {
                          final p = list[i];
                          final low = _isLow(p);
                          final exp = _isExpiring(p);
                          return Card(
                            child: ListTile(
                              title: Text(ns(p['name'])),
                              subtitle: Text(
                                '${ns(p['barcode'])}${ns(p['category']).isEmpty ? '' : '  |  ${ns(p['category'])}'}\n'
                                'تكلفة ${money(nd(p['cost']))}'
                                '${exp ? '  |  ينتهي ${fmtDay((p['expiry'] as Timestamp).toDate())}' : ''}',
                              ),
                              isThreeLine: true,
                              leading: CircleAvatar(
                                backgroundColor: low ? Colors.red : null,
                                child: Text(qtyStr(nd(p['qty'])), style: const TextStyle(fontSize: 11)),
                              ),
                              trailing: Text('${money(nd(p['price']))}\n${ns(p['unit'])}',
                                  textAlign: TextAlign.center, style: const TextStyle(fontWeight: FontWeight.bold)),
                              onTap: () => Navigator.push(
                                  context, MaterialPageRoute(builder: (_) => ProductEditScreen(product: p))),
                            ),
                          );
                        },
                      ),
              ),
            ],
          );
        },
      ),
    );
  }
}

class ProductEditScreen extends StatefulWidget {
  final Map<String, dynamic>? product;
  const ProductEditScreen({super.key, this.product});
  @override
  State<ProductEditScreen> createState() => _ProductEditScreenState();
}

class _ProductEditScreenState extends State<ProductEditScreen> {
  late final Map<String, dynamic>? p = widget.product;
  late final barcode = TextEditingController(text: ns(p?['barcode']));
  late final name = TextEditingController(text: ns(p?['name']));
  late final category = TextEditingController(text: ns(p?['category']));
  late final price = TextEditingController(text: p == null ? '' : '${nd(p!['price'])}');
  late final cost = TextEditingController(text: p == null ? '' : '${nd(p!['cost'])}');
  late final qty = TextEditingController(text: p == null ? '' : qtyStr(nd(p!['qty'])));
  late final minQty = TextEditingController(text: p == null || nd(p!['minQty']) == 0 ? '' : qtyStr(nd(p!['minQty'])));
  late String unit = unitNames.contains(ns(p?['unit'])) ? ns(p?['unit']) : unitNames.first;
  late DateTime? expiry = p?['expiry'] is Timestamp ? (p!['expiry'] as Timestamp).toDate() : null;
  late bool forKitchen = p?['forKitchen'] == true;
  late bool active = p?['active'] != false;
  bool saving = false;

  Future<void> _scan() async {
    final v = await scanBarcode(context);
    if (v != null) setState(() => barcode.text = v);
  }

  Future<void> _pickExpiry() async {
    final d = await showDatePicker(
      context: context,
      initialDate: expiry ?? DateTime.now().add(const Duration(days: 90)),
      firstDate: DateTime(2020),
      lastDate: DateTime(2100),
    );
    if (d != null) setState(() => expiry = d);
  }

  Future<void> _save() async {
    if (saving) return;
    final nm = name.text.trim();
    final pr = parseNum(price);
    if (nm.isEmpty) return toast(context, 'اكتب اسم المنتج');
    if (pr == null || pr < 0) return toast(context, 'اكتب سعر البيع');
    final code = barcode.text.trim();
    setState(() => saving = true);
    final myId = p == null ? '' : p!['id'] as String;
    if (code.isNotEmpty) {
      try {
        final q = await Store.col('products').where('barcode', isEqualTo: code).limit(3).get().timeout(const Duration(seconds: 6));
        if (q.docs.any((d) => d.id != myId)) {
          if (!mounted) return;
          setState(() => saving = false);
          return toast(context, 'الباركود ده مستخدم لمنتج تاني');
        }
      } catch (_) {}
    }
    final newQty = parseNum(qty) ?? 0;
    final data = <String, dynamic>{
      'name': nm,
      'barcode': code,
      'category': category.text.trim(),
      'unit': unit,
      'price': pr,
      'cost': parseNum(cost) ?? 0,
      'qty': newQty,
      'minQty': parseNum(minQty) ?? 0,
      'expiry': expiry == null ? null : Timestamp.fromDate(expiry!),
      'forKitchen': forKitchen,
      'active': active,
      'updatedAt': Timestamp.now(),
    };
    if (p == null) {
      data['createdAt'] = Timestamp.now();
      Store.col('products').doc().set(data);
      logAct('إضافة منتج', nm);
    } else {
      Store.col('products').doc(myId).set(data, SetOptions(merge: true));
      if (nd(p!['price']) != pr) logAct('تغيير سعر', '$nm: ${money(nd(p!['price']))} ← ${money(pr)}');
      if (nd(p!['qty']) != newQty) logAct('تعديل كمية', '$nm: ${qtyStr(nd(p!['qty']))} ← ${qtyStr(newQty)}');
    }
    liveRefreshSoon();
    if (!mounted) return;
    Navigator.pop(context);
  }

  Future<void> _delete() async {
    final x = p;
    if (x == null) return;
    if (!await confirmDialog(context, 'مسح المنتج؟ هيتنقل لخانة "استوك" وتقدر ترجعه منها.\nهيتسجل باسم: ${Session.name}')) return;
    final id = x['id'] as String;
    final data = Map<String, dynamic>.from(x)..remove('id');
    final b = Store.batch();
    b.set(Store.col('deleted_products').doc(id), {
      ...data,
      'deletedBy': Session.name,
      'deletedRole': Session.role,
      'deletedAt': Timestamp.now(),
    });
    b.delete(Store.col('products').doc(id));
    b.commit();
    logAct('حذف منتج', ns(x['name']));
    liveRefreshSoon();
    if (!mounted) return;
    Navigator.pop(context);
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: Text(p == null ? 'منتج جديد' : 'تعديل منتج')),
      body: PageList(
        padding: const EdgeInsets.all(16),
        children: [
          Row(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Expanded(child: tf('الباركود', barcode, type: TextInputType.number)),
              const SizedBox(width: 8),
              if (canScan)
                Padding(
                  padding: const EdgeInsets.only(top: 6),
                  child: IconButton.filledTonal(onPressed: _scan, icon: const Icon(Icons.qr_code_scanner)),
                ),
              Padding(
                padding: const EdgeInsets.only(top: 6),
                child: IconButton.filledTonal(
                  tooltip: 'توليد باركود',
                  onPressed: () => setState(() => barcode.text = genBarcode()),
                  icon: const Icon(Icons.auto_awesome),
                ),
              ),
            ],
          ),
          tf('اسم المنتج', name, type: kText),
          tf('الفئة (مثال: ألبان، مشروبات)', category, type: kText),
          DropdownButtonFormField<String>(
            value: unit,
            decoration: const InputDecoration(label: Text('الوحدة'), border: OutlineInputBorder()),
            items: [for (final u in unitNames) DropdownMenuItem(value: u, child: Text(u))],
            onChanged: (v) => setState(() => unit = v ?? unitNames.first),
          ),
          const SizedBox(height: 12),
          Row(children: [
            Expanded(child: tf('سعر البيع', price)),
            const SizedBox(width: 8),
            Expanded(child: tf('التكلفة', cost)),
          ]),
          Row(children: [
            Expanded(child: tf('الكمية في المخزن', qty)),
            const SizedBox(width: 8),
            Expanded(child: tf('حد الطلب (تنبيه نقص)', minQty)),
          ]),
          Card(
            child: ListTile(
              leading: const Icon(Icons.event),
              title: Text(expiry == null ? 'تاريخ الصلاحية (اختياري)' : 'ينتهي: ${fmtDay(expiry!)}'),
              trailing: expiry == null
                  ? null
                  : IconButton(onPressed: () => setState(() => expiry = null), icon: const Icon(Icons.close)),
              onTap: _pickExpiry,
            ),
          ),
          SwitchListTile(
            title: const Text('بيتحضّر في المطبخ'),
            subtitle: const Text('لو شغّلتها، المنتج ده بيتبعت للمطبخ مع الفاتورة'),
            value: forKitchen,
            onChanged: (v) => setState(() => forKitchen = v),
          ),
          SwitchListTile(title: const Text('شغال (ظاهر في الكاشير)'), value: active, onChanged: (v) => setState(() => active = v)),
          const SizedBox(height: 8),
          FilledButton(
            onPressed: saving ? null : _save,
            child: Padding(padding: const EdgeInsets.all(12), child: Text(saving ? 'جاري الحفظ...' : 'حفظ')),
          ),
          if (p != null)
            Padding(
              padding: const EdgeInsets.only(top: 12),
              child: OutlinedButton.icon(
                onPressed: _delete,
                icon: const Icon(Icons.delete, color: Colors.red),
                label: const Text('مسح المنتج (ينتقل لـ استوك)', style: TextStyle(color: Colors.red)),
              ),
            ),
          const SizedBox(height: 40),
        ],
      ),
    );
  }
}

// ======================= استوك (المنتجات المحذوفة) =======================

class DeletedStockScreen extends StatefulWidget {
  const DeletedStockScreen({super.key});
  @override
  State<DeletedStockScreen> createState() => _DeletedStockScreenState();
}

class _DeletedStockScreenState extends State<DeletedStockScreen> {
  late final Stream<List<Map<String, dynamic>>> _s = Store.watch('deleted_products', Store.col('deleted_products'), serverSeconds: 30);

  Future<void> _restore(Map<String, dynamic> x) async {
    if (!await confirmDialog(context, 'ترجّع "${ns(x['name'])}" للمخزن؟')) return;
    final id = x['id'] as String;
    final data = Map<String, dynamic>.from(x)
      ..remove('id')
      ..remove('deletedBy')
      ..remove('deletedRole')
      ..remove('deletedAt');
    final b = Store.batch();
    b.set(Store.col('products').doc(id), data);
    b.delete(Store.col('deleted_products').doc(id));
    b.commit();
    logAct('استرجاع منتج من استوك', ns(x['name']));
    liveRefreshSoon();
  }

  Future<void> _purge(Map<String, dynamic> x) async {
    if (!await confirmDialog(context, 'مسح "${ns(x['name'])}" نهائياً؟ مفيش رجوع.')) return;
    Store.col('deleted_products').doc(x['id'] as String).delete();
    logAct('مسح نهائي من استوك', ns(x['name']));
    liveRefreshSoon();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('استوك (المنتجات المحذوفة)')),
      body: Live(
        stream: _s,
        builder: (context, rows) {
          final list = [...rows]..sort((a, b) => tsOf(b, 'deletedAt').compareTo(tsOf(a, 'deletedAt')));
          if (list.isEmpty) return emptyNote('لا يوجد منتجات محذوفة');
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              for (final x in list)
                Card(
                  child: ListTile(
                    isThreeLine: true,
                    title: Text('${ns(x['name'])}  -  ${ns(x['barcode'])}'),
                    subtitle: Text(
                      '${qtyStr(nd(x['qty']))} ${ns(x['unit'])}  |  سعر ${money(nd(x['price']))}  |  ${ns(x['category'])}\n'
                      'اتمسح بواسطة: ${ns(x['deletedBy'])}  |  ${fmtTs(x['deletedAt'])}',
                    ),
                    trailing: Row(
                      mainAxisSize: MainAxisSize.min,
                      children: [
                        IconButton(tooltip: 'استرجاع', icon: const Icon(Icons.restore), onPressed: () => _restore(x)),
                        if (Session.can({'manager'}))
                          IconButton(
                              tooltip: 'مسح نهائي',
                              icon: const Icon(Icons.delete_forever, color: Colors.red),
                              onPressed: () => _purge(x)),
                      ],
                    ),
                  ),
                ),
            ],
          );
        },
      ),
    );
  }
}

// ======================= الجرد =======================

class StocktakeScreen extends StatelessWidget {
  const StocktakeScreen({super.key});
  @override
  Widget build(BuildContext context) {
    return DefaultTabController(
      length: 2,
      child: Scaffold(
        appBar: AppBar(
          title: const Text('الجرد'),
          bottom: const TabBar(tabs: [Tab(text: 'جرد جديد'), Tab(text: 'سجل الجرد')]),
        ),
        body: const TabBarView(children: [_NewStocktake(), _StocktakeHistory()]),
      ),
    );
  }
}

class _NewStocktake extends StatefulWidget {
  const _NewStocktake();
  @override
  State<_NewStocktake> createState() => _NewStocktakeState();
}

class _NewStocktakeState extends State<_NewStocktake> {
  final search = TextEditingController();
  String category = '';
  final Map<String, TextEditingController> counted = {};
  bool saving = false;

  TextEditingController _c(String id) => counted.putIfAbsent(id, () => TextEditingController());

  Future<void> _commit(List<Map<String, dynamic>> all) async {
    if (saving) return;
    final lines = <Map<String, dynamic>>[];
    for (final p in all) {
      final t = _c(p['id'] as String).text.trim().replaceAll(',', '.');
      if (t.isEmpty) continue;
      final v = double.tryParse(t);
      if (v == null || v < 0) continue;
      final sys = nd(p['qty']);
      lines.add({
        'pid': p['id'],
        'name': ns(p['name']),
        'system': sys,
        'counted': v,
        'diff': v - sys,
        'cost': nd(p['cost']),
      });
    }
    if (lines.isEmpty) return toast(context, 'اكتب الكمية الفعلية لمنتج واحد على الأقل');
    final diffs = lines.where((l) => nd(l['diff']).abs() > 0.0001).toList();
    final valDiff = diffs.fold<double>(0, (s, l) => s + nd(l['diff']) * nd(l['cost']));
    if (!await confirmDialog(context,
        'تم جرد ${lines.length} منتج، منهم ${diffs.length} فيهم فرق.\nقيمة الفرق بالتكلفة: ${money(valDiff)}\nهيتعدّل المخزن للكميات الفعلية. تكمل؟')) {
      return;
    }
    setState(() => saving = true);
    var b = Store.batch();
    var n = 0;
    for (final l in diffs) {
      b.set(Store.col('products').doc(l['pid'] as String), {'qty': l['counted'], 'updatedAt': Timestamp.now()}, SetOptions(merge: true));
      n++;
      if (n >= 400) {
        b.commit();
        b = Store.batch();
        n = 0;
      }
    }
    b.set(Store.col('stocktakes').doc(), {
      'ts': Timestamp.now(),
      'by': Session.name,
      'items': lines.length,
      'diffItems': diffs.length,
      'valueDiff': valDiff,
      'lines': diffs,
    });
    b.commit();
    logAct('اعتماد جرد', '${lines.length} منتج، فرق ${money(valDiff)}');
    liveRefreshSoon();
    for (final c in counted.values) {
      c.clear();
    }
    if (!mounted) return;
    setState(() => saving = false);
    toast(context, 'تم اعتماد الجرد');
  }

  @override
  Widget build(BuildContext context) {
    return Live(
      stream: Store.products,
      builder: (context, all0) {
        final all = all0.where((p) => p['active'] != false).toList();
        final cats = <String>{for (final p in all) if (ns(p['category']).isNotEmpty) ns(p['category'])}.toList()..sort();
        final q = search.text.trim().toLowerCase();
        final list = all.where((p) {
          if (category.isNotEmpty && ns(p['category']) != category) return false;
          if (q.isNotEmpty && !(ns(p['name']).toLowerCase().contains(q) || ns(p['barcode']).contains(q))) return false;
          return true;
        }).toList()
          ..sort((a, b) => ns(a['name']).compareTo(ns(b['name'])));
        return Column(
          children: [
            Padding(
              padding: const EdgeInsets.all(12),
              child: Row(
                children: [
                  Expanded(
                    child: TextField(
                      controller: search,
                      decoration: const InputDecoration(
                          prefixIcon: Icon(Icons.search), hintText: 'ابحث بالاسم أو الباركود', border: OutlineInputBorder()),
                      onChanged: (_) => setState(() {}),
                    ),
                  ),
                  if (cats.isNotEmpty) ...[
                    const SizedBox(width: 8),
                    DropdownButton<String>(
                      value: cats.contains(category) ? category : '',
                      items: [
                        const DropdownMenuItem(value: '', child: Text('كل الفئات')),
                        for (final c in cats) DropdownMenuItem(value: c, child: Text(c)),
                      ],
                      onChanged: (v) => setState(() => category = v ?? ''),
                    ),
                  ],
                ],
              ),
            ),
            Expanded(
              child: list.isEmpty
                  ? emptyNote('لا يوجد منتجات')
                  : ListView.builder(
                      padding: const EdgeInsets.fromLTRB(12, 0, 12, 12),
                      itemCount: list.length,
                      itemBuilder: (c, i) {
                        final p = list[i];
                        final ctrl = _c(p['id'] as String);
                        final t = double.tryParse(ctrl.text.trim().replaceAll(',', '.'));
                        final diff = t == null ? null : t - nd(p['qty']);
                        return Card(
                          child: Padding(
                            padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 6),
                            child: Row(
                              children: [
                                Expanded(
                                  child: Column(
                                    crossAxisAlignment: CrossAxisAlignment.start,
                                    children: [
                                      Text(ns(p['name']), style: const TextStyle(fontWeight: FontWeight.bold)),
                                      Text('${ns(p['barcode'])}  |  في السيستم: ${qtyStr(nd(p['qty']))} ${ns(p['unit'])}',
                                          style: const TextStyle(fontSize: 12)),
                                    ],
                                  ),
                                ),
                                if (diff != null && diff.abs() > 0.0001)
                                  Padding(
                                    padding: const EdgeInsets.symmetric(horizontal: 8),
                                    child: Text(diff > 0 ? '+${qtyStr(diff)}' : qtyStr(diff),
                                        style: TextStyle(color: diff > 0 ? Colors.green : Colors.red, fontWeight: FontWeight.bold)),
                                  ),
                                SizedBox(
                                  width: 100,
                                  child: TextField(
                                    controller: ctrl,
                                    keyboardType: const TextInputType.numberWithOptions(decimal: true),
                                    decoration: const InputDecoration(hintText: 'الفعلي', isDense: true, border: OutlineInputBorder()),
                                    onChanged: (_) => setState(() {}),
                                  ),
                                ),
                              ],
                            ),
                          ),
                        );
                      },
                    ),
            ),
            Padding(
              padding: const EdgeInsets.all(12),
              child: SizedBox(
                width: double.infinity,
                child: FilledButton.icon(
                  onPressed: saving ? null : () => _commit(all),
                  icon: const Icon(Icons.check_circle),
                  label: Padding(
                    padding: const EdgeInsets.all(12),
                    child: Text(saving ? 'جاري الحفظ...' : 'اعتماد الجرد'),
                  ),
                ),
              ),
            ),
          ],
        );
      },
    );
  }
}

class _StocktakeHistory extends StatefulWidget {
  const _StocktakeHistory();
  @override
  State<_StocktakeHistory> createState() => _StocktakeHistoryState();
}

class _StocktakeHistoryState extends State<_StocktakeHistory> {
  late final Stream<List<Map<String, dynamic>>> _s =
      Store.watch('stocktakes', Store.col('stocktakes').orderBy('ts', descending: true).limit(50), serverSeconds: 60);

  @override
  Widget build(BuildContext context) {
    return Live(
      stream: _s,
      builder: (context, rows) {
        if (rows.isEmpty) return emptyNote('لا يوجد جرد سابق');
        return PageList(
          padding: const EdgeInsets.all(12),
          children: [
            for (final r in rows)
              Card(
                child: ListTile(
                  title: Text('${fmtTs(r['ts'])}  -  ${ns(r['by'])}'),
                  subtitle: Text('${ni(r['items'])} منتج  |  ${ni(r['diffItems'])} فيهم فرق  |  قيمة الفرق ${money(nd(r['valueDiff']))}'),
                  onTap: () {
                    final lines = ((r['lines'] ?? []) as List).cast<Map<String, dynamic>>();
                    showDialog<void>(
                      context: context,
                      builder: (c) => AlertDialog(
                        title: const Text('فروق الجرد'),
                        content: SizedBox(
                          width: 420,
                          child: lines.isEmpty
                              ? const Text('مفيش فروق')
                              : ListView(
                                  shrinkWrap: true,
                                  children: [
                                    for (final l in lines)
                                      ListTile(
                                        dense: true,
                                        title: Text(ns(l['name'])),
                                        subtitle: Text('سيستم ${qtyStr(nd(l['system']))} ← فعلي ${qtyStr(nd(l['counted']))}'),
                                        trailing: Text(qtyStr(nd(l['diff'])),
                                            style: TextStyle(color: nd(l['diff']) > 0 ? Colors.green : Colors.red)),
                                      ),
                                  ],
                                ),
                        ),
                        actions: [TextButton(onPressed: () => Navigator.pop(c), child: const Text('تمام'))],
                      ),
                    );
                  },
                ),
              ),
          ],
        );
      },
    );
  }
}

// ======================= الكاشير =======================

class CartLine {
  final String pid;
  final String name;
  final String barcode;
  final String unit;
  final double price;
  final double cost;
  final bool forKitchen;
  double qty;
  CartLine({
    required this.pid,
    required this.name,
    required this.barcode,
    required this.unit,
    required this.price,
    required this.cost,
    this.forKitchen = false,
    this.qty = 1,
  });

  double get total => price * qty;

  Map<String, dynamic> toMap() => {
        'pid': pid,
        'name': name,
        'barcode': barcode,
        'unit': unit,
        'price': price,
        'cost': cost,
        'forKitchen': forKitchen,
        'qty': qty,
      };

  static CartLine fromMap(Map<String, dynamic> m) => CartLine(
        pid: ns(m['pid']),
        name: ns(m['name']),
        barcode: ns(m['barcode']),
        unit: ns(m['unit']),
        price: nd(m['price']),
        cost: nd(m['cost']),
        forKitchen: m['forKitchen'] == true,
        qty: nd(m['qty']),
      );
}

String normPhone(String s) => s.replaceAll(RegExp(r'[^0-9+]'), '');

class PosScreen extends StatefulWidget {
  const PosScreen({super.key});
  @override
  State<PosScreen> createState() => _PosScreenState();
}

class _PosScreenState extends State<PosScreen> {
  final List<CartLine> cart = [];
  List<Map<String, dynamic>> products = [];
  List<Map<String, dynamic>> areas = [];
  List<Map<String, dynamic>> held = [];
  final List<StreamSubscription<List<Map<String, dynamic>>>> _subs = [];

  final searchC = TextEditingController();
  final searchF = FocusNode();
  final phoneC = TextEditingController();
  final nameC = TextEditingController();
  final addrC = TextEditingController();
  final discC = TextEditingController();
  final feeC = TextEditingController();
  final paidC = TextEditingController();
  final noteC = TextEditingController();

  bool discPercent = false;
  String orderType = 'counter';
  String payMethod = 'cash';
  String? areaId;
  bool paidTouched = false;
  bool autoKitchen = false;
  String? kitchenDocId;
  List<Map<String, dynamic>> suggestions = [];
  double customerBalance = 0;
  Timer? _deb;
  bool saving = false;
  Map<String, dynamic>? saved;

  @override
  void initState() {
    super.initState();
    _subs.add(Store.products.listen((l) {
      if (mounted) setState(() => products = l);
    }));
    _subs.add(Store.areas.listen((l) {
      if (mounted) setState(() => areas = l);
    }));
    _subs.add(Store.watch('held', Store.col('held'), serverSeconds: 20).listen((l) {
      if (mounted) setState(() => held = l);
    }));
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (mounted) searchF.requestFocus();
    });
  }

  @override
  void dispose() {
    for (final s in _subs) {
      s.cancel();
    }
    _deb?.cancel();
    super.dispose();
  }

  // ---------- الحسابات ----------
  double get subtotal => cart.fold<double>(0, (s, l) => s + l.total);
  double get discount {
    final v = parseNum(discC) ?? 0;
    final d = discPercent ? subtotal * v / 100 : v;
    return d > subtotal ? subtotal : (d < 0 ? 0 : d);
  }

  double get vat => (subtotal - discount) * AppSettings.vat / 100;
  double get deliveryFee => orderType == 'delivery' ? (parseNum(feeC) ?? 0) : 0;
  double get total => subtotal - discount + vat + deliveryFee;
  double get paid => parseNum(paidC) ?? 0;

  void _syncPaid() {
    if (paidTouched) return;
    paidC.text = (payMethod == 'credit' || payMethod == 'cod') ? '0' : money(total);
  }

  void _recalc() {
    _syncPaid();
    setState(() {});
  }

  // ---------- المنتجات ----------
  List<Map<String, dynamic>> get matches {
    final q = searchC.text.trim().toLowerCase();
    if (q.isEmpty) return [];
    final out = <Map<String, dynamic>>[];
    for (final p in products) {
      if (p['active'] == false) continue;
      if (ns(p['barcode']) == q || ns(p['barcode']).startsWith(q) || ns(p['name']).toLowerCase().contains(q)) {
        out.add(p);
        if (out.length >= 8) break;
      }
    }
    return out;
  }

  Future<void> _add(Map<String, dynamic> p, {double? qty}) async {
    var q = qty ?? 1.0;
    final unit = ns(p['unit']);
    if (qty == null && (unit == 'كجم' || unit == 'لتر')) {
      final v = await askNumber(context, '${ns(p['name'])} - الكمية', label: 'الكمية ($unit)', initial: '1');
      if (v == null || v <= 0) return;
      q = v;
    }
    final pid = p['id'] as String;
    final i = cart.indexWhere((l) => l.pid == pid);
    setState(() {
      if (i >= 0) {
        cart[i].qty += q;
      } else {
        cart.add(CartLine(
          pid: pid,
          name: ns(p['name']),
          barcode: ns(p['barcode']),
          unit: unit,
          price: nd(p['price']),
          cost: nd(p['cost']),
          forKitchen: p['forKitchen'] == true,
          qty: q,
        ));
      }
      searchC.clear();
    });
    _recalc();
    searchF.requestFocus();
  }

  Future<void> _submitSearch(String v) async {
    final q = v.trim();
    if (q.isEmpty) return;
    final exact = products.where((p) => p['active'] != false && ns(p['barcode']) == q).toList();
    if (exact.isNotEmpty) {
      await _add(exact.first);
      return;
    }
    final m = matches;
    if (m.isNotEmpty) {
      await _add(m.first);
      return;
    }
    if (mounted) toast(context, 'مفيش منتج بالاسم أو الباركود ده');
    searchF.requestFocus();
  }

  Future<void> _scan() async {
    final code = await scanBarcode(context);
    if (code != null) await _submitSearch(code);
  }

  // ---------- العميل ----------
  void _onPhone(String v) {
    _deb?.cancel();
    final t = normPhone(v);
    setState(() => customerBalance = 0);
    if (t.length < 3) {
      setState(() => suggestions = []);
      return;
    }
    _deb = Timer(const Duration(milliseconds: 300), () async {
      try {
        final q = await Store.col('customers')
            .where('phone', isGreaterThanOrEqualTo: t)
            .where('phone', isLessThan: '$t\uf8ff')
            .limit(6)
            .get()
            .timeout(const Duration(seconds: 5));
        if (!mounted || normPhone(phoneC.text) != t) return;
        final list = Store.docsOf(q);
        setState(() => suggestions = list);
        final exact = list.where((c) => ns(c['phone']) == t).toList();
        if (exact.isNotEmpty) _pickCustomer(exact.first);
      } catch (_) {}
    });
  }

  void _pickCustomer(Map<String, dynamic> c) {
    setState(() {
      phoneC.text = ns(c['phone']);
      nameC.text = ns(c['name']);
      if (ns(c['address']).isNotEmpty) addrC.text = ns(c['address']);
      final a = ns(c['areaId']);
      if (a.isNotEmpty && areas.any((x) => x['id'] == a)) {
        areaId = a;
        if (orderType == 'delivery') feeC.text = money(nd(areas.firstWhere((x) => x['id'] == a)['fee']));
      }
      customerBalance = nd(c['balance']);
      suggestions = [];
    });
    _recalc();
  }

  // ---------- المطبخ ----------
  List<Map<String, dynamic>> _kitchenLines() {
    final k = cart.where((l) => l.forKitchen).toList();
    final src = k.isEmpty ? cart : k;
    return [for (final l in src) {'name': l.name, 'qty': l.qty, 'unit': l.unit}];
  }

  Future<void> _sendKitchen() async {
    if (cart.isEmpty) return toast(context, 'مفيش منتجات تتبعت للمطبخ');
    final ref = kitchenDocId == null ? Store.col('kitchen').doc() : Store.col('kitchen').doc(kitchenDocId);
    ref.set({
      'ts': Timestamp.now(),
      'status': 'new',
      'by': Session.name,
      'type': orderType,
      'label': nameC.text.trim().isNotEmpty ? nameC.text.trim() : (phoneC.text.trim().isNotEmpty ? phoneC.text.trim() : 'بدون اسم'),
      'note': noteC.text.trim(),
      'lines': _kitchenLines(),
    }, SetOptions(merge: true));
    setState(() => kitchenDocId = ref.id);
    liveRefreshSoon();
    toast(context, 'اتبعتت للمطبخ');
  }

  // ---------- التعليق ----------
  Future<void> _hold() async {
    if (cart.isEmpty) return toast(context, 'مفيش حاجة تتعلّق');
    final label = await askText(context, 'تعليق الفاتورة',
        label: 'اسم أو ملاحظة (اختياري)', initial: nameC.text.trim());
    if (label == null) return;
    Store.col('held').doc().set({
      'ts': Timestamp.now(),
      'by': Session.name,
      'label': label.isEmpty ? 'فاتورة معلّقة' : label,
      'cart': [for (final l in cart) l.toMap()],
      'phone': phoneC.text.trim(),
      'name': nameC.text.trim(),
      'address': addrC.text.trim(),
      'areaId': areaId ?? '',
      'orderType': orderType,
      'discount': discC.text.trim(),
      'discPercent': discPercent,
      'note': noteC.text.trim(),
    });
    liveRefreshSoon();
    if (!mounted) return;
    _reset();
    toast(context, 'اتعلّقت الفاتورة');
  }

  Future<void> _resume(Map<String, dynamic> h) async {
    if (cart.isNotEmpty && !await confirmDialog(context, 'الفاتورة الحالية هتتمسح. تكمل؟')) return;
    final lines = ((h['cart'] ?? []) as List).cast<Map<String, dynamic>>();
    setState(() {
      cart
        ..clear()
        ..addAll([for (final m in lines) CartLine.fromMap(m)]);
      phoneC.text = ns(h['phone']);
      nameC.text = ns(h['name']);
      addrC.text = ns(h['address']);
      areaId = ns(h['areaId']).isEmpty ? null : ns(h['areaId']);
      orderType = ns(h['orderType']).isEmpty ? 'counter' : ns(h['orderType']);
      discC.text = ns(h['discount']);
      discPercent = h['discPercent'] == true;
      noteC.text = ns(h['note']);
      saved = null;
      paidTouched = false;
    });
    Store.col('held').doc(h['id'] as String).delete();
    liveRefreshSoon();
    _recalc();
  }

  void _showHeld() {
    showDialog<void>(
      context: context,
      builder: (c) => AlertDialog(
        title: const Text('الفواتير المعلّقة'),
        content: SizedBox(
          width: 420,
          child: held.isEmpty
              ? const Text('لا يوجد فواتير معلّقة')
              : ListView(
                  shrinkWrap: true,
                  children: [
                    for (final h in held)
                      Card(
                        child: ListTile(
                          title: Text(ns(h['label'])),
                          subtitle: Text('${((h['cart'] ?? []) as List).length} صنف  |  ${ns(h['by'])}  |  ${fmtTs(h['ts'])}'),
                          onTap: () {
                            Navigator.pop(c);
                            _resume(h);
                          },
                          trailing: IconButton(
                            icon: const Icon(Icons.delete, color: Colors.red),
                            onPressed: () {
                              Store.col('held').doc(h['id'] as String).delete();
                              liveRefreshSoon();
                              Navigator.pop(c);
                            },
                          ),
                        ),
                      ),
                  ],
                ),
        ),
        actions: [TextButton(onPressed: () => Navigator.pop(c), child: const Text('إغلاق'))],
      ),
    );
  }

  // ---------- الحفظ ----------
  void _reset() {
    setState(() {
      cart.clear();
      phoneC.clear();
      nameC.clear();
      addrC.clear();
      discC.clear();
      feeC.clear();
      paidC.clear();
      noteC.clear();
      searchC.clear();
      discPercent = false;
      orderType = 'counter';
      payMethod = 'cash';
      areaId = null;
      paidTouched = false;
      kitchenDocId = null;
      suggestions = [];
      customerBalance = 0;
      saved = null;
      saving = false;
    });
    searchF.requestFocus();
  }

  Future<void> _checkout({required bool printNow}) async {
    if (saving || saved != null) return;
    if (cart.isEmpty) return toast(context, 'ضيف منتجات للفاتورة');
    final phone = normPhone(phoneC.text);
    final tot = double.parse(total.toStringAsFixed(2));
    final pd = paid;
    if (pd < 0) return toast(context, 'المبلغ المدفوع غير صحيح');
    final paidEff = pd > tot ? tot : pd;
    final remaining = double.parse((tot - paidEff).toStringAsFixed(2));
    if (orderType == 'delivery') {
      if (phone.isEmpty) return toast(context, 'التوصيل محتاج رقم العميل');
      if (addrC.text.trim().isEmpty) return toast(context, 'اكتب عنوان التوصيل');
      if (areaId == null) return toast(context, 'اختار المنطقة');
    }
    if (remaining > 0.005 && phone.isEmpty && payMethod != 'cod') {
      return toast(context, 'البيع الآجل أو المدفوع جزئياً محتاج رقم العميل');
    }
    setState(() => saving = true);
    final b = Store.batch();
    final serial = await Store.nextSerial(b, 'sale');
    final saleRef = Store.col('sales').doc();
    final area = areaId == null ? null : areas.where((x) => x['id'] == areaId).toList();
    final areaName = (area != null && area.isNotEmpty) ? ns(area.first['name']) : '';
    final costTotal = cart.fold<double>(0, (s, l) => s + l.cost * l.qty);
    final sale = <String, dynamic>{
      'serial': serial,
      'ts': Timestamp.now(),
      'by': Session.name,
      'role': Session.role,
      'device': deviceKind,
      'type': orderType,
      'lines': [for (final l in cart) l.toMap()],
      'subtotal': subtotal,
      'discount': discount,
      'vat': vat,
      'vatRate': AppSettings.vat,
      'deliveryFee': deliveryFee,
      'total': tot,
      'paid': paidEff,
      'received': pd,
      'change': pd > tot ? pd - tot : 0.0,
      'payMethod': payMethod,
      'customerPhone': phone,
      'customerName': nameC.text.trim(),
      'customerAddress': addrC.text.trim(),
      'areaId': areaId ?? '',
      'areaName': areaName,
      'note': noteC.text.trim(),
      'cost': costTotal,
      'returned': false,
      'canceled': false,
    };
    b.set(saleRef, sale);
    final known = {for (final p in products) p['id'] as String};
    for (final l in cart) {
      if (!known.contains(l.pid)) continue;
      b.set(Store.col('products').doc(l.pid), {'qty': FieldValue.increment(-l.qty), 'updatedAt': Timestamp.now()},
          SetOptions(merge: true));
    }
    if (phone.isNotEmpty) {
      b.set(
          Store.col('customers').doc(phone),
          {
            'phone': phone,
            'name': nameC.text.trim(),
            'address': addrC.text.trim(),
            'areaId': areaId ?? '',
            'areaName': areaName,
            'lastOrderAt': Timestamp.now(),
            'ordersCount': FieldValue.increment(1),
            'totalSpent': FieldValue.increment(tot),
            if (remaining > 0.005) 'balance': FieldValue.increment(remaining),
          },
          SetOptions(merge: true));
    }
    if (orderType == 'delivery') {
      b.set(Store.col('deliveries').doc(saleRef.id), {
        'saleId': saleRef.id,
        'serial': serial,
        'ts': Timestamp.now(),
        'status': 'new',
        'customerName': nameC.text.trim(),
        'customerPhone': phone,
        'address': addrC.text.trim(),
        'areaName': areaName,
        'fee': deliveryFee,
        'total': tot,
        'toCollect': remaining,
        'payMethod': payMethod,
        'driverId': '',
        'driverName': '',
        'note': noteC.text.trim(),
      });
    }
    if (kitchenDocId != null) {
      b.set(Store.col('kitchen').doc(kitchenDocId), {'serial': serial, 'saleId': saleRef.id, 'type': orderType},
          SetOptions(merge: true));
    } else if (autoKitchen) {
      b.set(Store.col('kitchen').doc(), {
        'ts': Timestamp.now(),
        'status': 'new',
        'by': Session.name,
        'type': orderType,
        'serial': serial,
        'saleId': saleRef.id,
        'label': nameC.text.trim().isNotEmpty ? nameC.text.trim() : serial,
        'note': noteC.text.trim(),
        'lines': _kitchenLines(),
      });
    }
    try {
      await b.commit().timeout(const Duration(seconds: 6));
    } on TimeoutException {
      // مفيش نت: العملية متخزنة على الجهاز وهتترفع لوحدها
    } catch (e) {
      if (!mounted) return;
      setState(() => saving = false);
      return toast(context, 'تعذر الحفظ: $e');
    }
    liveRefreshSoon();
    if (!mounted) return;
    final done = {...sale, 'id': saleRef.id};
    setState(() {
      saved = done;
      saving = false;
    });
    if (printNow || AppSettings.autoPrint) {
      Navigator.push(context, MaterialPageRoute(builder: (_) => InvoiceScreen(sale: done, autoPrint: true)));
    }
  }

  // ---------- الواجهة ----------
  Widget _searchBox() {
    final m = matches;
    return Column(
      crossAxisAlignment: CrossAxisAlignment.stretch,
      children: [
        Row(
          children: [
            Expanded(
              child: TextField(
                controller: searchC,
                focusNode: searchF,
                autofocus: true,
                decoration: const InputDecoration(
                  prefixIcon: Icon(Icons.qr_code_scanner),
                  hintText: 'امسح الباركود أو اكتب اسم المنتج',
                  border: OutlineInputBorder(),
                ),
                onChanged: (_) => setState(() {}),
                onSubmitted: _submitSearch,
              ),
            ),
            if (canScan) ...[
              const SizedBox(width: 8),
              IconButton.filled(onPressed: _scan, icon: const Icon(Icons.photo_camera)),
            ],
          ],
        ),
        if (m.isNotEmpty)
          Card(
            child: Column(
              children: [
                for (final p in m)
                  ListTile(
                    dense: true,
                    title: Text(ns(p['name'])),
                    subtitle: Text('${ns(p['barcode'])}  |  متاح ${qtyStr(nd(p['qty']))}'),
                    trailing: Text(money(nd(p['price'])), style: const TextStyle(fontWeight: FontWeight.bold)),
                    onTap: () => _add(p),
                  ),
              ],
            ),
          ),
      ],
    );
  }

  Widget _cartList() {
    if (cart.isEmpty) {
      return const Card(child: Padding(padding: EdgeInsets.all(28), child: Center(child: Text('الفاتورة فاضية - ضيف منتجات'))));
    }
    return Column(
      children: [
        for (var i = 0; i < cart.length; i++)
          Card(
            child: Padding(
              padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 6),
              child: Row(
                children: [
                  Expanded(
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        Text(cart[i].name, style: const TextStyle(fontWeight: FontWeight.bold)),
                        Text('${money(cart[i].price)} × ${qtyStr(cart[i].qty)} ${cart[i].unit}', style: const TextStyle(fontSize: 12)),
                      ],
                    ),
                  ),
                  IconButton(
                    visualDensity: VisualDensity.compact,
                    icon: const Icon(Icons.remove_circle_outline),
                    onPressed: () {
                      if (cart[i].qty > 1) {
                        cart[i].qty -= 1;
                      } else {
                        cart.removeAt(i);
                      }
                      _recalc();
                    },
                  ),
                  InkWell(
                    onTap: () async {
                      final v = await askNumber(context, cart[i].name, label: 'الكمية', initial: qtyStr(cart[i].qty));
                      if (v == null) return;
                      if (v <= 0) {
                        cart.removeAt(i);
                      } else {
                        cart[i].qty = v;
                      }
                      _recalc();
                    },
                    child: Padding(
                      padding: const EdgeInsets.symmetric(horizontal: 6),
                      child: Text(qtyStr(cart[i].qty), style: const TextStyle(fontSize: 16, fontWeight: FontWeight.bold)),
                    ),
                  ),
                  IconButton(
                    visualDensity: VisualDensity.compact,
                    icon: const Icon(Icons.add_circle_outline),
                    onPressed: () {
                      cart[i].qty += 1;
                      _recalc();
                    },
                  ),
                  SizedBox(
                    width: 74,
                    child: Text(money(cart[i].total), textAlign: TextAlign.end, style: const TextStyle(fontWeight: FontWeight.bold)),
                  ),
                  IconButton(
                    visualDensity: VisualDensity.compact,
                    icon: const Icon(Icons.close, color: Colors.red),
                    onPressed: () {
                      cart.removeAt(i);
                      _recalc();
                    },
                  ),
                ],
              ),
            ),
          ),
      ],
    );
  }

  Widget _customerCard() {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            const Text('العميل', style: TextStyle(fontWeight: FontWeight.bold)),
            const SizedBox(height: 8),
            SegmentedButton<String>(
              showSelectedIcon: false,
              segments: [
                for (final e in orderTypeNames.entries) ButtonSegment(value: e.key, label: Text(e.value)),
              ],
              selected: {orderType},
              onSelectionChanged: (s) {
                orderType = s.first;
                if (orderType == 'delivery' && areaId != null) {
                  final a = areas.where((x) => x['id'] == areaId).toList();
                  if (a.isNotEmpty) feeC.text = money(nd(a.first['fee']));
                }
                _recalc();
              },
            ),
            const SizedBox(height: 12),
            TextField(
              controller: phoneC,
              keyboardType: TextInputType.phone,
              decoration: const InputDecoration(
                prefixIcon: Icon(Icons.phone),
                label: Text('رقم العميل (ابحث بمجرد الكتابة)'),
                border: OutlineInputBorder(),
              ),
              onChanged: _onPhone,
            ),
            if (suggestions.isNotEmpty)
              Card(
                child: Column(
                  children: [
                    for (final c in suggestions)
                      ListTile(
                        dense: true,
                        leading: const Icon(Icons.person),
                        title: Text('${ns(c['name'])}  -  ${ns(c['phone'])}'),
                        subtitle: Text(ns(c['address'])),
                        onTap: () => _pickCustomer(c),
                      ),
                  ],
                ),
              ),
            const SizedBox(height: 12),
            TextField(
              controller: nameC,
              decoration: const InputDecoration(prefixIcon: Icon(Icons.person), label: Text('اسم العميل'), border: OutlineInputBorder()),
            ),
            if (customerBalance > 0.005)
              Padding(
                padding: const EdgeInsets.only(top: 8),
                child: Text('عليه مديونية سابقة: ${money(customerBalance)}',
                    style: const TextStyle(color: Colors.red, fontWeight: FontWeight.bold)),
              ),
            if (orderType == 'delivery') ...[
              const SizedBox(height: 12),
              TextField(
                controller: addrC,
                decoration: const InputDecoration(prefixIcon: Icon(Icons.home), label: Text('عنوان التوصيل'), border: OutlineInputBorder()),
              ),
              const SizedBox(height: 12),
              Row(
                children: [
                  Expanded(
                    flex: 3,
                    child: DropdownButtonFormField<String>(
                      value: areas.any((x) => x['id'] == areaId) ? areaId : null,
                      decoration: const InputDecoration(label: Text('المنطقة'), border: OutlineInputBorder()),
                      items: [
                        for (final a in areas.where((x) => x['active'] != false))
                          DropdownMenuItem(value: a['id'] as String, child: Text('${ns(a['name'])} (${money(nd(a['fee']))})')),
                      ],
                      onChanged: (v) {
                        areaId = v;
                        final a = areas.where((x) => x['id'] == v).toList();
                        if (a.isNotEmpty) feeC.text = money(nd(a.first['fee']));
                        _recalc();
                      },
                    ),
                  ),
                  const SizedBox(width: 8),
                  Expanded(
                    flex: 2,
                    child: TextField(
                      controller: feeC,
                      keyboardType: const TextInputType.numberWithOptions(decimal: true),
                      decoration: const InputDecoration(label: Text('رسوم التوصيل'), border: OutlineInputBorder()),
                      onChanged: (_) => _recalc(),
                    ),
                  ),
                ],
              ),
            ],
            const SizedBox(height: 12),
            TextField(
              controller: noteC,
              decoration: const InputDecoration(label: Text('ملاحظات (اختياري)'), border: OutlineInputBorder()),
            ),
          ],
        ),
      ),
    );
  }

  Widget _row(String a, String b, {bool bold = false, double size = 14, Color? color}) => Padding(
        padding: const EdgeInsets.symmetric(vertical: 3),
        child: Row(
          children: [
            Expanded(child: Text(a, style: TextStyle(fontSize: size, fontWeight: bold ? FontWeight.bold : FontWeight.normal))),
            Text(b, style: TextStyle(fontSize: size, fontWeight: bold ? FontWeight.bold : FontWeight.normal, color: color)),
          ],
        ),
      );

  Widget _totalsCard() {
    final tot = total;
    final change = paid > tot ? paid - tot : 0.0;
    final rest = tot - (paid > tot ? tot : paid);
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            _row('الإجمالي الفرعي', money(subtotal)),
            Row(
              children: [
                Expanded(
                  child: TextField(
                    controller: discC,
                    keyboardType: const TextInputType.numberWithOptions(decimal: true),
                    decoration: const InputDecoration(label: Text('خصم'), isDense: true, border: OutlineInputBorder()),
                    onChanged: (_) => _recalc(),
                  ),
                ),
                const SizedBox(width: 8),
                SegmentedButton<bool>(
                  showSelectedIcon: false,
                  segments: const [ButtonSegment(value: false, label: Text('مبلغ')), ButtonSegment(value: true, label: Text('%'))],
                  selected: {discPercent},
                  onSelectionChanged: (s) {
                    discPercent = s.first;
                    _recalc();
                  },
                ),
              ],
            ),
            if (discount > 0) _row('بعد الخصم', '- ${money(discount)}', color: Colors.green),
            if (vat > 0) _row('ضريبة ${AppSettings.vat}%', money(vat)),
            if (deliveryFee > 0) _row('رسوم التوصيل', money(deliveryFee)),
            const Divider(),
            _row('الإجمالي', '${money(tot)} ${AppSettings.currency}', bold: true, size: 22),
            const SizedBox(height: 8),
            Wrap(
              spacing: 8,
              runSpacing: 4,
              children: [
                for (final e in payNames.entries)
                  ChoiceChip(
                    label: Text(e.value),
                    selected: payMethod == e.key,
                    onSelected: (_) {
                      payMethod = e.key;
                      paidTouched = false;
                      _recalc();
                    },
                  ),
              ],
            ),
            const SizedBox(height: 10),
            TextField(
              controller: paidC,
              keyboardType: const TextInputType.numberWithOptions(decimal: true),
              decoration: const InputDecoration(label: Text('المدفوع'), border: OutlineInputBorder()),
              onChanged: (_) {
                paidTouched = true;
                setState(() {});
              },
            ),
            if (change > 0.005) _row('الباقي للعميل', money(change), bold: true, color: Colors.green),
            if (rest > 0.005) _row('المتبقي (آجل / عند الاستلام)', money(rest), bold: true, color: Colors.red),
          ],
        ),
      ),
    );
  }

  Widget _actions() {
    final s = saved;
    if (s != null) {
      return Card(
        color: Colors.green.withAlpha(40),
        child: Padding(
          padding: const EdgeInsets.all(14),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.stretch,
            children: [
              Text('تم حفظ الفاتورة ${ns(s['serial'])} ✓', style: const TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
              if (nd(s['change']) > 0.005) Text('الباقي للعميل: ${money(nd(s['change']))}'),
              const SizedBox(height: 10),
              Wrap(
                spacing: 8,
                runSpacing: 8,
                children: [
                  FilledButton.icon(
                    onPressed: () => Navigator.push(context, MaterialPageRoute(builder: (_) => InvoiceScreen(sale: s))),
                    icon: const Icon(Icons.print),
                    label: const Text('طباعة / عرض'),
                  ),
                  if (ns(s['customerPhone']).isNotEmpty)
                    OutlinedButton.icon(
                      onPressed: () => sendWhatsApp(s),
                      icon: const Icon(Icons.chat),
                      label: const Text('واتساب'),
                    ),
                  OutlinedButton.icon(onPressed: _reset, icon: const Icon(Icons.add), label: const Text('فاتورة جديدة')),
                ],
              ),
            ],
          ),
        ),
      );
    }
    return Column(
      crossAxisAlignment: CrossAxisAlignment.stretch,
      children: [
        SwitchListTile(
          dense: true,
          title: const Text('إرسال للمطبخ مع الحفظ'),
          value: autoKitchen,
          onChanged: (v) => setState(() => autoKitchen = v),
        ),
        Row(
          children: [
            Expanded(
              child: FilledButton.icon(
                onPressed: saving ? null : () => _checkout(printNow: false),
                icon: const Icon(Icons.check),
                label: Padding(padding: const EdgeInsets.all(12), child: Text(saving ? 'جاري الحفظ...' : 'حفظ')),
              ),
            ),
            const SizedBox(width: 8),
            Expanded(
              child: FilledButton.tonalIcon(
                onPressed: saving ? null : () => _checkout(printNow: true),
                icon: const Icon(Icons.print),
                label: const Padding(padding: EdgeInsets.all(12), child: Text('حفظ وطباعة')),
              ),
            ),
          ],
        ),
        const SizedBox(height: 8),
        Wrap(
          spacing: 8,
          runSpacing: 8,
          alignment: WrapAlignment.center,
          children: [
            OutlinedButton.icon(onPressed: _hold, icon: const Icon(Icons.pause_circle_outline), label: const Text('تعليق')),
            OutlinedButton.icon(
              onPressed: _sendKitchen,
              icon: const Icon(Icons.restaurant),
              label: Text(kitchenDocId == null ? 'إرسال للمطبخ' : 'أُرسلت للمطبخ ✓'),
            ),
            OutlinedButton.icon(onPressed: _showHeld, icon: const Icon(Icons.list_alt), label: Text('المعلّقة (${held.length})')),
            OutlinedButton.icon(
              onPressed: cart.isEmpty
                  ? null
                  : () async {
                      if (await confirmDialog(context, 'مسح الفاتورة الحالية؟')) _reset();
                    },
              icon: const Icon(Icons.delete_outline),
              label: const Text('مسح'),
            ),
          ],
        ),
      ],
    );
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: const Text('الكاشير'),
        actions: [
          if (held.isNotEmpty)
            Padding(
              padding: const EdgeInsets.symmetric(horizontal: 6),
              child: ActionChip(avatar: const Icon(Icons.pause_circle_outline, size: 18), label: Text('${held.length}'), onPressed: _showHeld),
            ),
        ],
      ),
      body: LayoutBuilder(
        builder: (context, cons) {
          final left = PageList(
            padding: const EdgeInsets.all(12),
            children: [_searchBox(), const SizedBox(height: 8), _cartList(), const SizedBox(height: 60)],
          );
          final right = PageList(
            padding: const EdgeInsets.all(12),
            children: [_customerCard(), _totalsCard(), const SizedBox(height: 8), _actions(), const SizedBox(height: 60)],
          );
          if (cons.maxWidth >= 900) {
            return Row(children: [Expanded(flex: 5, child: left), Expanded(flex: 4, child: right)]);
          }
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              _searchBox(),
              const SizedBox(height: 8),
              _cartList(),
              const SizedBox(height: 8),
              _customerCard(),
              _totalsCard(),
              const SizedBox(height: 8),
              _actions(),
              const SizedBox(height: 60),
            ],
          );
        },
      ),
    );
  }
}

Future<void> sendWhatsApp(Map<String, dynamic> sale) async {
  var p = normPhone(ns(sale['customerPhone']));
  if (p.startsWith('0')) p = '20${p.substring(1)}';
  final lines = StringBuffer()
    ..writeln('${AppSettings.shopName}')
    ..writeln('فاتورة ${ns(sale['serial'])}')
    ..writeln(fmtTs(sale['ts']));
  for (final l in ((sale['lines'] ?? []) as List).cast<Map<String, dynamic>>()) {
    lines.writeln('${ns(l['name'])}  ${qtyStr(nd(l['qty']))} × ${money(nd(l['price']))}');
  }
  lines.writeln('الإجمالي: ${money(nd(sale['total']))} ${AppSettings.currency}');
  if (nd(sale['total']) - nd(sale['paid']) > 0.005) {
    lines.writeln('المتبقي: ${money(nd(sale['total']) - nd(sale['paid']))}');
  }
  lines.writeln(AppSettings.footer);
  await launchUrl(Uri.parse('https://wa.me/$p?text=${Uri.encodeComponent(lines.toString())}'),
      mode: LaunchMode.externalApplication);
}

// ======================= الفاتورة والطباعة =======================

class ReceiptView extends StatelessWidget {
  final Map<String, dynamic> sale;
  final double width;
  const ReceiptView({super.key, required this.sale, required this.width});

  Widget _l(String a, String b, {bool bold = false, double size = 12}) => Padding(
        padding: const EdgeInsets.symmetric(vertical: 1.5),
        child: Row(
          children: [
            Expanded(child: Text(a, style: TextStyle(fontSize: size, fontWeight: bold ? FontWeight.bold : FontWeight.normal))),
            Text(b, style: TextStyle(fontSize: size, fontWeight: bold ? FontWeight.bold : FontWeight.normal)),
          ],
        ),
      );

  @override
  Widget build(BuildContext context) {
    final lines = ((sale['lines'] ?? []) as List).cast<Map<String, dynamic>>();
    final total = nd(sale['total']);
    final paid = nd(sale['paid']);
    final rest = total - paid;
    final type = ns(sale['type']);
    return DefaultTextStyle(
      style: const TextStyle(color: Colors.black, fontSize: 12),
      child: Container(
        width: width,
        color: Colors.white,
        padding: const EdgeInsets.all(10),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          mainAxisSize: MainAxisSize.min,
          children: [
            Text(AppSettings.shopName, textAlign: TextAlign.center, style: const TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
            if (AppSettings.phone.isNotEmpty) Text(AppSettings.phone, textAlign: TextAlign.center, style: const TextStyle(fontSize: 11)),
            if (AppSettings.address.isNotEmpty) Text(AppSettings.address, textAlign: TextAlign.center, style: const TextStyle(fontSize: 11)),
            const Divider(color: Colors.black54),
            if (sale['returned'] == true)
              const Text('*** مرتجع ***', textAlign: TextAlign.center, style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold)),
            _l('فاتورة', ns(sale['serial']), bold: true),
            _l('التاريخ', fmtTs(sale['ts']), size: 11),
            _l('الكاشير', ns(sale['by']), size: 11),
            _l('النوع', orderTypeNames[type] ?? type, size: 11),
            if (ns(sale['customerName']).isNotEmpty || ns(sale['customerPhone']).isNotEmpty)
              _l('العميل', '${ns(sale['customerName'])} ${ns(sale['customerPhone'])}', size: 11),
            if (type == 'delivery') ...[
              _l('العنوان', ns(sale['customerAddress']), size: 11),
              if (ns(sale['areaName']).isNotEmpty) _l('المنطقة', ns(sale['areaName']), size: 11),
            ],
            const Divider(color: Colors.black54),
            for (final l in lines) ...[
              Text(ns(l['name']), style: const TextStyle(fontWeight: FontWeight.bold)),
              _l('${qtyStr(nd(l['qty']))} × ${money(nd(l['price']))}', money(nd(l['qty']) * nd(l['price']))),
            ],
            const Divider(color: Colors.black54),
            _l('الإجمالي الفرعي', money(nd(sale['subtotal']))),
            if (nd(sale['discount']) > 0) _l('خصم', '- ${money(nd(sale['discount']))}'),
            if (nd(sale['vat']) > 0) _l('ضريبة', money(nd(sale['vat']))),
            if (nd(sale['deliveryFee']) > 0) _l('رسوم التوصيل', money(nd(sale['deliveryFee']))),
            _l('الإجمالي', '${money(total)} ${AppSettings.currency}', bold: true, size: 15),
            _l('طريقة الدفع', payNames[ns(sale['payMethod'])] ?? ns(sale['payMethod']), size: 11),
            _l('المدفوع', money(paid), size: 11),
            if (nd(sale['change']) > 0.005) _l('الباقي للعميل', money(nd(sale['change'])), size: 11),
            if (rest > 0.005) _l('المتبقي', money(rest), bold: true),
            if (ns(sale['note']).isNotEmpty) _l('ملاحظات', ns(sale['note']), size: 11),
            const Divider(color: Colors.black54),
            Text(AppSettings.footer, textAlign: TextAlign.center, style: const TextStyle(fontSize: 11)),
          ],
        ),
      ),
    );
  }
}

class InvoiceScreen extends StatefulWidget {
  final Map<String, dynamic> sale;
  final bool autoPrint;
  const InvoiceScreen({super.key, required this.sale, this.autoPrint = false});
  @override
  State<InvoiceScreen> createState() => _InvoiceScreenState();
}

class _InvoiceScreenState extends State<InvoiceScreen> {
  final key = GlobalKey();
  String paper = AppSettings.paper;

  @override
  void initState() {
    super.initState();
    if (widget.autoPrint) {
      WidgetsBinding.instance.addPostFrameCallback((_) async {
        await Future.delayed(const Duration(milliseconds: 500));
        if (mounted) _print();
      });
    }
  }

  Future<void> _print() async {
    try {
      await printBoundary(key, paper, ns(widget.sale['serial']));
    } catch (e) {
      if (mounted) toast(context, 'تعذر الطباعة: $e');
    }
  }

  Future<void> _return() async {
    final s = widget.sale;
    if (!await confirmDialog(context, 'عمل مرتجع كامل للفاتورة ${ns(s['serial'])}؟\nالمنتجات هترجع للمخزن.')) return;
    final b = Store.batch();
    final id = s['id'] as String;
    b.set(Store.col('sales').doc(id),
        {'returned': true, 'returnedAt': Timestamp.now(), 'returnedBy': Session.name}, SetOptions(merge: true));
    for (final l in ((s['lines'] ?? []) as List).cast<Map<String, dynamic>>()) {
      b.set(Store.col('products').doc(ns(l['pid'])), {'qty': FieldValue.increment(nd(l['qty']))}, SetOptions(merge: true));
    }
    final phone = ns(s['customerPhone']);
    if (phone.isNotEmpty) {
      final rest = nd(s['total']) - nd(s['paid']);
      b.set(
          Store.col('customers').doc(phone),
          {
            'totalSpent': FieldValue.increment(-nd(s['total'])),
            if (rest > 0.005) 'balance': FieldValue.increment(-rest),
          },
          SetOptions(merge: true));
    }
    if (ns(s['type']) == 'delivery') {
      b.set(Store.col('deliveries').doc(id), {'status': 'canceled'}, SetOptions(merge: true));
    }
    b.commit();
    logAct('مرتجع فاتورة', '${ns(s['serial'])}  ${money(nd(s['total']))}');
    liveRefreshSoon();
    if (!mounted) return;
    Navigator.pop(context);
  }

  @override
  Widget build(BuildContext context) {
    final s = widget.sale;
    return Scaffold(
      appBar: AppBar(title: Text('فاتورة ${ns(s['serial'])}')),
      body: Column(
        children: [
          Padding(
            padding: const EdgeInsets.all(12),
            child: Wrap(
              spacing: 10,
              runSpacing: 6,
              crossAxisAlignment: WrapCrossAlignment.center,
              children: [
                DropdownButton<String>(
                  value: paper,
                  items: const [
                    DropdownMenuItem(value: '58', child: Text('58 mm')),
                    DropdownMenuItem(value: '80', child: Text('80 mm')),
                    DropdownMenuItem(value: 'A5', child: Text('A5')),
                    DropdownMenuItem(value: 'A4', child: Text('A4')),
                  ],
                  onChanged: (v) => setState(() => paper = v ?? '80'),
                ),
                FilledButton.icon(onPressed: _print, icon: const Icon(Icons.print), label: const Text('طباعة')),
                if (ns(s['customerPhone']).isNotEmpty)
                  OutlinedButton.icon(onPressed: () => sendWhatsApp(s), icon: const Icon(Icons.chat), label: const Text('واتساب')),
                if (Session.can({'manager', 'cashier'}) && s['returned'] != true)
                  OutlinedButton.icon(
                    onPressed: _return,
                    icon: const Icon(Icons.undo, color: Colors.red),
                    label: const Text('مرتجع', style: TextStyle(color: Colors.red)),
                  ),
              ],
            ),
          ),
          Expanded(
            child: SingleChildScrollView(
              padding: const EdgeInsets.all(12),
              child: Center(child: RepaintBoundary(key: key, child: ReceiptView(sale: s, width: paperWidth(paper)))),
            ),
          ),
        ],
      ),
    );
  }
}

// ======================= قائمة الفواتير =======================

class InvoicesScreen extends StatefulWidget {
  const InvoicesScreen({super.key});
  @override
  State<InvoicesScreen> createState() => _InvoicesScreenState();
}

class _InvoicesScreenState extends State<InvoicesScreen> {
  String period = 'today';
  DateTimeRange? range;
  final search = TextEditingController();
  late Stream<List<Map<String, dynamic>>> _s = _make();

  Stream<List<Map<String, dynamic>>> _make() {
    final b = boundsOf(period, range);
    return Store.watch('sales:${b.$1.millisecondsSinceEpoch}:${b.$2.millisecondsSinceEpoch}', rangeQuery('sales', b), serverSeconds: 30);
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('الفواتير')),
      body: Column(
        children: [
          Padding(
            padding: const EdgeInsets.fromLTRB(12, 12, 12, 4),
            child: Column(
              children: [
                RangeBar(
                  period: period,
                  range: range,
                  onChanged: (p, r) => setState(() {
                    period = p;
                    range = r;
                    _s = _make();
                  }),
                ),
                const SizedBox(height: 8),
                TextField(
                  controller: search,
                  decoration: const InputDecoration(
                      prefixIcon: Icon(Icons.search), hintText: 'رقم الفاتورة أو اسم/رقم العميل', border: OutlineInputBorder()),
                  onChanged: (_) => setState(() {}),
                ),
              ],
            ),
          ),
          Expanded(
            child: Live(
              stream: _s,
              builder: (context, all) {
                final q = search.text.trim().toLowerCase();
                final list = all.where((x) {
                  if (q.isEmpty) return true;
                  return ns(x['serial']).toLowerCase().contains(q) ||
                      ns(x['customerPhone']).contains(q) ||
                      ns(x['customerName']).toLowerCase().contains(q);
                }).toList()
                  ..sort((a, b) => tsOf(b).compareTo(tsOf(a)));
                final valid = list.where((x) => x['returned'] != true && x['canceled'] != true).toList();
                final total = valid.fold<double>(0, (s, x) => s + nd(x['total']));
                return Column(
                  children: [
                    Padding(
                      padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 4),
                      child: Align(
                        alignment: AlignmentDirectional.centerStart,
                        child: Text('${valid.length} فاتورة  |  الإجمالي: ${money(total)} ${AppSettings.currency}',
                            style: const TextStyle(fontWeight: FontWeight.bold)),
                      ),
                    ),
                    Expanded(
                      child: list.isEmpty
                          ? emptyNote('لا يوجد فواتير')
                          : ListView.builder(
                              padding: const EdgeInsets.fromLTRB(12, 0, 12, 24),
                              itemCount: list.length,
                              itemBuilder: (c, i) {
                                final x = list[i];
                                final returned = x['returned'] == true;
                                final rest = nd(x['total']) - nd(x['paid']);
                                return Card(
                                  child: ListTile(
                                    leading: Icon(
                                      ns(x['type']) == 'delivery' ? Icons.delivery_dining : Icons.receipt_long,
                                      color: returned ? Colors.red : null,
                                    ),
                                    title: Text('${ns(x['serial'])}${returned ? '  (مرتجع)' : ''}'),
                                    subtitle: Text(
                                      '${fmtTs(x['ts'])}  |  ${ns(x['by'])}\n'
                                      '${ns(x['customerName'])} ${ns(x['customerPhone'])}${rest > 0.005 && !returned ? '   متبقي ${money(rest)}' : ''}',
                                    ),
                                    isThreeLine: true,
                                    trailing: Text(money(nd(x['total'])),
                                        style: const TextStyle(fontWeight: FontWeight.bold, fontSize: 16)),
                                    onTap: () => Navigator.push(context, MaterialPageRoute(builder: (_) => InvoiceScreen(sale: x))),
                                  ),
                                );
                              },
                            ),
                    ),
                  ],
                );
              },
            ),
          ),
        ],
      ),
    );
  }
}

// ======================= العملاء =======================

Future<void> callPhone(String phone) async {
  await launchUrl(Uri.parse('tel:$phone'), mode: LaunchMode.externalApplication);
}

Future<void> chatPhone(String phone) async {
  var p = normPhone(phone);
  if (p.startsWith('0')) p = '20${p.substring(1)}';
  await launchUrl(Uri.parse('https://wa.me/$p'), mode: LaunchMode.externalApplication);
}

Future<void> editCustomer(BuildContext context, Map<String, dynamic>? c) async {
  final phone = TextEditingController(text: ns(c?['phone']));
  final name = TextEditingController(text: ns(c?['name']));
  final addr = TextEditingController(text: ns(c?['address']));
  final notes = TextEditingController(text: ns(c?['notes']));
  final ok = await showDialog<bool>(
    context: context,
    builder: (ctx) => AlertDialog(
      title: Text(c == null ? 'عميل جديد' : 'تعديل عميل'),
      content: SingleChildScrollView(
        child: Column(mainAxisSize: MainAxisSize.min, children: [
          if (c == null) tf('رقم التليفون', phone, type: kPhone),
          tf('الاسم', name, type: kText),
          tf('العنوان', addr, type: kText),
          tf('ملاحظات', notes, type: kText),
        ]),
      ),
      actions: [
        TextButton(onPressed: () => Navigator.pop(ctx, false), child: const Text('إلغاء')),
        FilledButton(onPressed: () => Navigator.pop(ctx, true), child: const Text('حفظ')),
      ],
    ),
  );
  if (ok != true) return;
  final id = c == null ? normPhone(phone.text) : ns(c['phone']);
  if (id.isEmpty) return;
  Store.col('customers').doc(id).set({
    'phone': id,
    'name': name.text.trim(),
    'address': addr.text.trim(),
    'notes': notes.text.trim(),
    if (c == null) 'createdAt': Timestamp.now(),
  }, SetOptions(merge: true));
  logAct(c == null ? 'إضافة عميل' : 'تعديل عميل', '${name.text.trim()} $id');
  liveRefreshSoon();
}

class CustomersScreen extends StatefulWidget {
  const CustomersScreen({super.key});
  @override
  State<CustomersScreen> createState() => _CustomersScreenState();
}

class _CustomersScreenState extends State<CustomersScreen> {
  final search = TextEditingController();
  bool debtOnly = false;

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('العملاء')),
      floatingActionButton: FloatingActionButton.extended(
        onPressed: () => editCustomer(context, null),
        icon: const Icon(Icons.person_add),
        label: const Text('عميل جديد'),
      ),
      body: Live(
        stream: Store.customers,
        builder: (context, all) {
          final q = search.text.trim().toLowerCase();
          final list = all.where((c) {
            if (debtOnly && nd(c['balance']) <= 0.005) return false;
            if (q.isEmpty) return true;
            return ns(c['name']).toLowerCase().contains(q) || ns(c['phone']).contains(q);
          }).toList()
            ..sort((a, b) => tsOf(b, 'lastOrderAt').compareTo(tsOf(a, 'lastOrderAt')));
          final debts = all.fold<double>(0, (s, c) => s + (nd(c['balance']) > 0 ? nd(c['balance']) : 0));
          return Column(
            children: [
              Padding(
                padding: const EdgeInsets.all(12),
                child: Column(
                  children: [
                    TextField(
                      controller: search,
                      decoration: const InputDecoration(
                          prefixIcon: Icon(Icons.search), hintText: 'ابحث بالاسم أو الرقم', border: OutlineInputBorder()),
                      onChanged: (_) => setState(() {}),
                    ),
                    Row(
                      children: [
                        FilterChip(label: const Text('عليهم مديونية'), selected: debtOnly, onSelected: (v) => setState(() => debtOnly = v)),
                        const Spacer(),
                        Text('${list.length} عميل  |  مديونيات: ${money(debts)}', style: const TextStyle(fontSize: 12)),
                      ],
                    ),
                  ],
                ),
              ),
              Expanded(
                child: list.isEmpty
                    ? emptyNote('لا يوجد عملاء')
                    : ListView.builder(
                        padding: const EdgeInsets.fromLTRB(12, 0, 12, 90),
                        itemCount: list.length,
                        itemBuilder: (c, i) {
                          final x = list[i];
                          final bal = nd(x['balance']);
                          return Card(
                            child: ListTile(
                              leading: const CircleAvatar(child: Icon(Icons.person)),
                              title: Text(ns(x['name']).isEmpty ? ns(x['phone']) : '${ns(x['name'])}  -  ${ns(x['phone'])}'),
                              subtitle: Text('${ni(x['ordersCount'])} طلب  |  مشتريات ${money(nd(x['totalSpent']))}\n${ns(x['address'])}'),
                              isThreeLine: true,
                              trailing: bal > 0.005
                                  ? Text('عليه ${money(bal)}', style: const TextStyle(color: Colors.red, fontWeight: FontWeight.bold))
                                  : null,
                              onTap: () => Navigator.push(context, MaterialPageRoute(builder: (_) => CustomerDetailScreen(customer: x))),
                            ),
                          );
                        },
                      ),
              ),
            ],
          );
        },
      ),
    );
  }
}

class CustomerDetailScreen extends StatefulWidget {
  final Map<String, dynamic> customer;
  const CustomerDetailScreen({super.key, required this.customer});
  @override
  State<CustomerDetailScreen> createState() => _CustomerDetailScreenState();
}

class _CustomerDetailScreenState extends State<CustomerDetailScreen> {
  late final String phone = ns(widget.customer['phone']);
  late final Stream<List<Map<String, dynamic>>> _sales =
      Store.watch('cust_sales_$phone', Store.col('sales').where('customerPhone', isEqualTo: phone), serverSeconds: 60);

  Future<void> _pay(double bal) async {
    final v = await askNumber(context, 'تسجيل دفعة من العميل', label: 'المبلغ (المديونية ${money(bal)})', max: bal);
    if (v == null || v <= 0) return;
    final b = Store.batch();
    b.set(Store.col('customers').doc(phone), {'balance': FieldValue.increment(-v)}, SetOptions(merge: true));
    b.set(Store.col('customer_payments').doc(), {
      'phone': phone,
      'name': ns(widget.customer['name']),
      'amount': v,
      'ts': Timestamp.now(),
      'by': Session.name,
    });
    b.commit();
    logAct('دفعة عميل', '$phone  ${money(v)}');
    liveRefreshSoon();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: Text(ns(widget.customer['name']).isEmpty ? phone : ns(widget.customer['name']))),
      body: Live(
        stream: Store.customers,
        builder: (context, all) {
          final c = all.firstWhere((x) => x['id'] == phone, orElse: () => widget.customer);
          final bal = nd(c['balance']);
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              Card(
                child: Padding(
                  padding: const EdgeInsets.all(14),
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Text(phone, textDirection: TextDirection.ltr, style: const TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
                      if (ns(c['address']).isNotEmpty) Text(ns(c['address'])),
                      if (ns(c['notes']).isNotEmpty) Text('ملاحظات: ${ns(c['notes'])}'),
                      const SizedBox(height: 6),
                      Text('${ni(c['ordersCount'])} طلب  |  إجمالي المشتريات: ${money(nd(c['totalSpent']))}'),
                      if (bal > 0.005)
                        Text('المديونية: ${money(bal)}',
                            style: const TextStyle(fontSize: 20, fontWeight: FontWeight.bold, color: Colors.red)),
                      const SizedBox(height: 8),
                      Wrap(
                        spacing: 8,
                        runSpacing: 8,
                        children: [
                          OutlinedButton.icon(onPressed: () => callPhone(phone), icon: const Icon(Icons.call), label: const Text('اتصال')),
                          OutlinedButton.icon(onPressed: () => chatPhone(phone), icon: const Icon(Icons.chat), label: const Text('واتساب')),
                          OutlinedButton.icon(onPressed: () => editCustomer(context, c), icon: const Icon(Icons.edit), label: const Text('تعديل')),
                          if (bal > 0.005)
                            FilledButton.icon(onPressed: () => _pay(bal), icon: const Icon(Icons.payments), label: const Text('تسجيل دفعة')),
                        ],
                      ),
                    ],
                  ),
                ),
              ),
              const Padding(
                padding: EdgeInsets.fromLTRB(4, 12, 4, 8),
                child: Text('فواتير العميل', style: TextStyle(fontWeight: FontWeight.bold)),
              ),
              Live(
                stream: _sales,
                builder: (context, rows) {
                  final list = [...rows]..sort((a, b) => tsOf(b).compareTo(tsOf(a)));
                  if (list.isEmpty) return emptyNote('لا يوجد فواتير');
                  return Column(
                    children: [
                      for (final x in list)
                        Card(
                          child: ListTile(
                            title: Text('${ns(x['serial'])}${x['returned'] == true ? '  (مرتجع)' : ''}'),
                            subtitle: Text(fmtTs(x['ts'])),
                            trailing: Text(money(nd(x['total'])), style: const TextStyle(fontWeight: FontWeight.bold)),
                            onTap: () => Navigator.push(context, MaterialPageRoute(builder: (_) => InvoiceScreen(sale: x))),
                          ),
                        ),
                    ],
                  );
                },
              ),
              const SizedBox(height: 40),
            ],
          );
        },
      ),
    );
  }
}

// ======================= المناطق =======================

class AreasScreen extends StatelessWidget {
  const AreasScreen({super.key});

  Future<void> _edit(BuildContext context, Map<String, dynamic>? a) async {
    final name = TextEditingController(text: ns(a?['name']));
    final fee = TextEditingController(text: a == null ? '' : money(nd(a['fee'])));
    final eta = TextEditingController(text: a == null || nd(a['eta']) == 0 ? '' : qtyStr(nd(a['eta'])));
    var active = a?['active'] != false;
    final ok = await showDialog<bool>(
      context: context,
      builder: (c) => StatefulBuilder(
        builder: (c, setS) => AlertDialog(
          title: Text(a == null ? 'منطقة جديدة' : 'تعديل منطقة'),
          content: SingleChildScrollView(
            child: Column(mainAxisSize: MainAxisSize.min, children: [
              tf('اسم المنطقة', name, type: kText),
              tf('رسوم التوصيل', fee),
              tf('الوقت المتوقع (دقيقة)', eta),
              SwitchListTile(title: const Text('شغالة'), value: active, onChanged: (v) => setS(() => active = v)),
            ]),
          ),
          actions: [
            TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('إلغاء')),
            FilledButton(onPressed: () => Navigator.pop(c, true), child: const Text('حفظ')),
          ],
        ),
      ),
    );
    if (ok != true || name.text.trim().isEmpty) return;
    final data = {
      'name': name.text.trim(),
      'fee': parseNum(fee) ?? 0,
      'eta': parseNum(eta) ?? 0,
      'active': active,
    };
    if (a == null) {
      Store.col('areas').doc().set(data);
    } else {
      Store.col('areas').doc(a['id'] as String).set(data, SetOptions(merge: true));
    }
    logAct(a == null ? 'إضافة منطقة' : 'تعديل منطقة', name.text.trim());
    liveRefreshSoon();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('مناطق التوصيل')),
      floatingActionButton: FloatingActionButton.extended(
        onPressed: () => _edit(context, null),
        icon: const Icon(Icons.add_location_alt),
        label: const Text('منطقة جديدة'),
      ),
      body: Live(
        stream: Store.areas,
        builder: (context, all) {
          final list = [...all]..sort((a, b) => ns(a['name']).compareTo(ns(b['name'])));
          if (list.isEmpty) return emptyNote('أضف مناطق التوصيل ورسوم كل منطقة');
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              for (final a in list)
                Card(
                  child: ListTile(
                    leading: const CircleAvatar(child: Icon(Icons.location_on)),
                    title: Text('${ns(a['name'])}${a['active'] == false ? '  (موقوفة)' : ''}'),
                    subtitle: Text('رسوم التوصيل ${money(nd(a['fee']))}${nd(a['eta']) > 0 ? '  |  ${qtyStr(nd(a['eta']))} دقيقة' : ''}'),
                    trailing: Row(
                      mainAxisSize: MainAxisSize.min,
                      children: [
                        IconButton(icon: const Icon(Icons.edit), onPressed: () => _edit(context, a)),
                        IconButton(
                          icon: const Icon(Icons.delete, color: Colors.red),
                          onPressed: () async {
                            if (!await confirmDialog(context, 'مسح منطقة "${ns(a['name'])}"؟')) return;
                            Store.col('areas').doc(a['id'] as String).delete();
                            logAct('مسح منطقة', ns(a['name']));
                            liveRefreshSoon();
                          },
                        ),
                      ],
                    ),
                  ),
                ),
              const SizedBox(height: 60),
            ],
          );
        },
      ),
    );
  }
}

// ======================= التوصيل =======================

const Map<String, String> deliveryStatusNames = {
  'new': 'جديد',
  'preparing': 'قيد التجهيز',
  'out': 'خرج للتوصيل',
  'delivered': 'تم التسليم',
  'canceled': 'ملغي',
};

class DeliveriesScreen extends StatefulWidget {
  const DeliveriesScreen({super.key});
  @override
  State<DeliveriesScreen> createState() => _DeliveriesScreenState();
}

class _DeliveriesScreenState extends State<DeliveriesScreen> {
  late final Stream<List<Map<String, dynamic>>> _active =
      Store.watch('deliveries_active', Store.col('deliveries').where('status', whereIn: ['new', 'preparing', 'out']), serverSeconds: 20);
  late final Stream<List<Map<String, dynamic>>> _today =
      Store.watch('deliveries_today_${dayStart(DateTime.now()).millisecondsSinceEpoch}', rangeQuery('deliveries', boundsOf('today', null)), serverSeconds: 30);

  Future<void> _setStatus(Map<String, dynamic> d, String status) async {
    final id = d['id'] as String;
    if (status == 'out' && ns(d['driverId']).isEmpty) {
      await _assignDriver(d, thenOut: true);
      return;
    }
    if (status == 'delivered') {
      final collect = nd(d['toCollect']);
      final b = Store.batch();
      b.set(Store.col('deliveries').doc(id),
          {'status': 'delivered', 'deliveredAt': Timestamp.now(), 'collected': collect, 'toCollect': 0.0}, SetOptions(merge: true));
      if (collect > 0.005) {
        final saleId = ns(d['saleId']);
        if (saleId.isNotEmpty) {
          b.set(Store.col('sales').doc(saleId), {'paid': nd(d['total']), 'codCollected': true}, SetOptions(merge: true));
        }
        final phone = ns(d['customerPhone']);
        if (phone.isNotEmpty) {
          b.set(Store.col('customers').doc(phone), {'balance': FieldValue.increment(-collect)}, SetOptions(merge: true));
        }
      }
      b.commit();
      logAct('تسليم توصيل', ns(d['serial']));
    } else {
      Store.col('deliveries').doc(id).set({'status': status}, SetOptions(merge: true));
    }
    liveRefreshSoon();
  }

  Future<void> _assignDriver(Map<String, dynamic> d, {bool thenOut = false}) async {
    List<Map<String, dynamic>> drivers;
    try {
      final s = await Store.col('employees').get().timeout(const Duration(seconds: 8));
      drivers = Store.docsOf(s).where((e) => ns(e['role']) == 'driver' && e['active'] != false).toList();
    } catch (_) {
      drivers = [];
    }
    if (!mounted) return;
    if (drivers.isEmpty) {
      toast(context, 'ضيف موظف بوظيفة "مندوب توصيل" الأول من الموظفين');
      return;
    }
    final pick = await showDialog<Map<String, dynamic>>(
      context: context,
      builder: (c) => SimpleDialog(
        title: const Text('اختار المندوب'),
        children: [
          for (final e in drivers)
            SimpleDialogOption(onPressed: () => Navigator.pop(c, e), child: Text(ns(e['name']), style: const TextStyle(fontSize: 16))),
        ],
      ),
    );
    if (pick == null) return;
    Store.col('deliveries').doc(d['id'] as String).set({
      'driverId': pick['id'],
      'driverName': ns(pick['name']),
      if (thenOut) 'status': 'out',
    }, SetOptions(merge: true));
    logAct('تعيين مندوب', '${ns(d['serial'])} ← ${ns(pick['name'])}');
    liveRefreshSoon();
  }

  Widget _card(Map<String, dynamic> d) {
    final st = ns(d['status']);
    final collect = nd(d['toCollect']);
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              children: [
                Expanded(child: Text(ns(d['serial']), style: const TextStyle(fontSize: 16, fontWeight: FontWeight.bold))),
                Chip(label: Text(deliveryStatusNames[st] ?? st)),
              ],
            ),
            Text('${ns(d['customerName'])}  ${ns(d['customerPhone'])}'),
            Text('${ns(d['areaName'])} - ${ns(d['address'])}'),
            Text('الإجمالي ${money(nd(d['total']))}${collect > 0.005 ? '   |   يتحصّل: ${money(collect)}' : '   |   مدفوع'}',
                style: TextStyle(fontWeight: FontWeight.bold, color: collect > 0.005 ? Colors.red : Colors.green)),
            Text('المندوب: ${ns(d['driverName']).isEmpty ? 'لم يتحدد' : ns(d['driverName'])}  |  ${fmtTs(d['ts'])}',
                style: const TextStyle(fontSize: 12)),
            if (ns(d['note']).isNotEmpty) Text('ملاحظة: ${ns(d['note'])}', style: const TextStyle(fontSize: 12)),
            const SizedBox(height: 8),
            Wrap(
              spacing: 8,
              runSpacing: 8,
              children: [
                OutlinedButton.icon(onPressed: () => callPhone(ns(d['customerPhone'])), icon: const Icon(Icons.call), label: const Text('اتصال')),
                OutlinedButton.icon(onPressed: () => chatPhone(ns(d['customerPhone'])), icon: const Icon(Icons.chat), label: const Text('واتساب')),
                if (st == 'new' || st == 'preparing')
                  OutlinedButton.icon(onPressed: () => _assignDriver(d), icon: const Icon(Icons.two_wheeler), label: const Text('مندوب')),
                if (st == 'new') FilledButton(onPressed: () => _setStatus(d, 'preparing'), child: const Text('بدء التجهيز')),
                if (st == 'new' || st == 'preparing') FilledButton(onPressed: () => _setStatus(d, 'out'), child: const Text('خرج للتوصيل')),
                if (st == 'out') FilledButton(onPressed: () => _setStatus(d, 'delivered'), child: const Text('تم التسليم')),
              ],
            ),
          ],
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    return DefaultTabController(
      length: 2,
      child: Scaffold(
        appBar: AppBar(
          title: const Text('التوصيل'),
          bottom: const TabBar(tabs: [Tab(text: 'شغّال'), Tab(text: 'طلبات اليوم')]),
        ),
        body: TabBarView(
          children: [
            Live(
              stream: _active,
              builder: (context, rows) {
                final list = [...rows]..sort((a, b) => tsOf(a).compareTo(tsOf(b)));
                if (list.isEmpty) return emptyNote('لا يوجد توصيل شغّال');
                return PageList(padding: const EdgeInsets.all(12), children: [for (final d in list) _card(d), const SizedBox(height: 40)]);
              },
            ),
            Live(
              stream: _today,
              builder: (context, rows) {
                final list = [...rows]..sort((a, b) => tsOf(b).compareTo(tsOf(a)));
                if (list.isEmpty) return emptyNote('لا يوجد توصيل النهاردة');
                final byDriver = <String, int>{};
                for (final d in list) {
                  if (ns(d['status']) == 'delivered') {
                    final n = ns(d['driverName']).isEmpty ? 'بدون مندوب' : ns(d['driverName']);
                    byDriver[n] = (byDriver[n] ?? 0) + 1;
                  }
                }
                return PageList(
                  padding: const EdgeInsets.all(12),
                  children: [
                    if (byDriver.isNotEmpty)
                      Card(
                        child: Padding(
                          padding: const EdgeInsets.all(12),
                          child: Text('تم تسليمه النهاردة: ${byDriver.entries.map((e) => '${e.key} (${e.value})').join('  |  ')}'),
                        ),
                      ),
                    for (final d in list) _card(d),
                    const SizedBox(height: 40),
                  ],
                );
              },
            ),
          ],
        ),
      ),
    );
  }
}

// ======================= المطبخ =======================

class KitchenScreen extends StatefulWidget {
  const KitchenScreen({super.key});
  @override
  State<KitchenScreen> createState() => _KitchenScreenState();
}

class _KitchenScreenState extends State<KitchenScreen> {
  late final Stream<List<Map<String, dynamic>>> _s =
      Store.watch('kitchen_active', Store.col('kitchen').where('status', whereIn: ['new', 'preparing', 'ready']), serverSeconds: 10);
  Timer? _t;

  @override
  void initState() {
    super.initState();
    _t = Timer.periodic(const Duration(seconds: 30), (_) {
      if (mounted) setState(() {});
    });
  }

  @override
  void dispose() {
    _t?.cancel();
    super.dispose();
  }

  void _set(Map<String, dynamic> k, String status) {
    Store.col('kitchen').doc(k['id'] as String).set({'status': status, '${status}At': Timestamp.now()}, SetOptions(merge: true));
    liveRefreshSoon();
  }

  Widget _card(Map<String, dynamic> k) {
    final st = ns(k['status']);
    final mins = DateTime.now().difference(tsOf(k)).inMinutes;
    final color = st == 'ready' ? Colors.green : (mins > 15 ? Colors.red : (st == 'preparing' ? Colors.orange : null));
    final lines = ((k['lines'] ?? []) as List).cast<Map<String, dynamic>>();
    return SizedBox(
      width: 300,
      child: Card(
        shape: RoundedRectangleBorder(
          borderRadius: BorderRadius.circular(12),
          side: BorderSide(color: color ?? Colors.transparent, width: 2),
        ),
        child: Padding(
          padding: const EdgeInsets.all(12),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Row(
                children: [
                  Expanded(
                      child: Text(ns(k['serial']).isEmpty ? ns(k['label']) : '${ns(k['serial'])}  ${ns(k['label'])}',
                          style: const TextStyle(fontSize: 15, fontWeight: FontWeight.bold))),
                  Text('$mins د', style: TextStyle(fontWeight: FontWeight.bold, color: color)),
                ],
              ),
              Text('${orderTypeNames[ns(k['type'])] ?? ns(k['type'])}  |  ${fmtTs(k['ts'])}', style: const TextStyle(fontSize: 11)),
              const Divider(),
              for (final l in lines)
                Padding(
                  padding: const EdgeInsets.symmetric(vertical: 2),
                  child: Text('${qtyStr(nd(l['qty']))} ${ns(l['unit'])}  ×  ${ns(l['name'])}', style: const TextStyle(fontSize: 15)),
                ),
              if (ns(k['note']).isNotEmpty)
                Padding(padding: const EdgeInsets.only(top: 6), child: Text('ملاحظة: ${ns(k['note'])}', style: const TextStyle(color: Colors.orange))),
              const SizedBox(height: 8),
              SizedBox(
                width: double.infinity,
                child: st == 'new'
                    ? FilledButton(onPressed: () => _set(k, 'preparing'), child: const Text('بدء التحضير'))
                    : (st == 'preparing'
                        ? FilledButton(onPressed: () => _set(k, 'ready'), child: const Text('جاهز ✓'))
                        : FilledButton.tonal(onPressed: () => _set(k, 'done'), child: const Text('تم التسليم'))),
              ),
            ],
          ),
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('المطبخ')),
      body: Live(
        stream: _s,
        builder: (context, rows) {
          final list = [...rows]..sort((a, b) => tsOf(a).compareTo(tsOf(b)));
          if (list.isEmpty) return emptyNote('لا يوجد طلبات في المطبخ');
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              Wrap(spacing: 10, runSpacing: 10, children: [for (final k in list) _card(k)]),
              const SizedBox(height: 40),
            ],
          );
        },
      ),
    );
  }
}

// ======================= الموردين =======================

Future<Map<String, dynamic>?> pickProduct(BuildContext context) {
  final search = TextEditingController();
  return showDialog<Map<String, dynamic>>(
    context: context,
    builder: (ctx) => StatefulBuilder(
      builder: (ctx, setS) => AlertDialog(
        title: const Text('اختار المنتج'),
        content: SizedBox(
          width: 460,
          height: 440,
          child: Column(
            children: [
              TextField(
                controller: search,
                autofocus: true,
                decoration: const InputDecoration(prefixIcon: Icon(Icons.search), hintText: 'اسم أو باركود', border: OutlineInputBorder()),
                onChanged: (_) => setS(() {}),
              ),
              const SizedBox(height: 8),
              Expanded(
                child: Live(
                  stream: Store.products,
                  builder: (c, all) {
                    final q = search.text.trim().toLowerCase();
                    final list = all.where((p) {
                      if (p['active'] == false) return false;
                      if (q.isEmpty) return true;
                      return ns(p['name']).toLowerCase().contains(q) || ns(p['barcode']).contains(q);
                    }).toList()
                      ..sort((a, b) => ns(a['name']).compareTo(ns(b['name'])));
                    return ListView.builder(
                      itemCount: list.length > 60 ? 60 : list.length,
                      itemBuilder: (c, i) => ListTile(
                        dense: true,
                        title: Text(ns(list[i]['name'])),
                        subtitle: Text('${ns(list[i]['barcode'])}  |  متاح ${qtyStr(nd(list[i]['qty']))}'),
                        onTap: () => Navigator.pop(ctx, list[i]),
                      ),
                    );
                  },
                ),
              ),
            ],
          ),
        ),
        actions: [TextButton(onPressed: () => Navigator.pop(ctx), child: const Text('إغلاق'))],
      ),
    ),
  );
}

Future<void> editSupplier(BuildContext context, Map<String, dynamic>? s) async {
  final name = TextEditingController(text: ns(s?['name']));
  final phone = TextEditingController(text: ns(s?['phone']));
  final addr = TextEditingController(text: ns(s?['address']));
  final notes = TextEditingController(text: ns(s?['notes']));
  final ok = await showDialog<bool>(
    context: context,
    builder: (c) => AlertDialog(
      title: Text(s == null ? 'مورد جديد' : 'تعديل مورد'),
      content: SingleChildScrollView(
        child: Column(mainAxisSize: MainAxisSize.min, children: [
          tf('اسم المورد / الشركة', name, type: kText),
          tf('التليفون', phone, type: kPhone),
          tf('العنوان', addr, type: kText),
          tf('ملاحظات', notes, type: kText),
        ]),
      ),
      actions: [
        TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('إلغاء')),
        FilledButton(onPressed: () => Navigator.pop(c, true), child: const Text('حفظ')),
      ],
    ),
  );
  if (ok != true || name.text.trim().isEmpty) return;
  final data = {
    'name': name.text.trim(),
    'phone': phone.text.trim(),
    'address': addr.text.trim(),
    'notes': notes.text.trim(),
  };
  if (s == null) {
    Store.col('suppliers').doc().set({...data, 'balance': 0.0, 'createdAt': Timestamp.now()});
  } else {
    Store.col('suppliers').doc(s['id'] as String).set(data, SetOptions(merge: true));
  }
  logAct(s == null ? 'إضافة مورد' : 'تعديل مورد', name.text.trim());
  liveRefreshSoon();
}

class SuppliersScreen extends StatelessWidget {
  const SuppliersScreen({super.key});
  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('الموردين')),
      floatingActionButton: FloatingActionButton.extended(
        onPressed: () => editSupplier(context, null),
        icon: const Icon(Icons.add_business),
        label: const Text('مورد جديد'),
      ),
      body: Live(
        stream: Store.suppliers,
        builder: (context, all) {
          final list = [...all]..sort((a, b) => nd(b['balance']).compareTo(nd(a['balance'])));
          if (list.isEmpty) return emptyNote('لا يوجد موردين');
          final total = all.fold<double>(0, (s, x) => s + (nd(x['balance']) > 0 ? nd(x['balance']) : 0));
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              Padding(padding: const EdgeInsets.all(6), child: Text('إجمالي اللي علينا للموردين: ${money(total)}', style: const TextStyle(fontWeight: FontWeight.bold))),
              for (final s in list)
                Card(
                  child: ListTile(
                    leading: const CircleAvatar(child: Icon(Icons.local_shipping)),
                    title: Text(ns(s['name'])),
                    subtitle: Text(ns(s['phone'])),
                    trailing: nd(s['balance']) > 0.005
                        ? Text('علينا ${money(nd(s['balance']))}', style: const TextStyle(color: Colors.red, fontWeight: FontWeight.bold))
                        : const Text('خالص', style: TextStyle(color: Colors.green)),
                    onTap: () => Navigator.push(context, MaterialPageRoute(builder: (_) => SupplierDetailScreen(supplier: s))),
                  ),
                ),
              const SizedBox(height: 60),
            ],
          );
        },
      ),
    );
  }
}

class SupplierDetailScreen extends StatefulWidget {
  final Map<String, dynamic> supplier;
  const SupplierDetailScreen({super.key, required this.supplier});
  @override
  State<SupplierDetailScreen> createState() => _SupplierDetailScreenState();
}

class _SupplierDetailScreenState extends State<SupplierDetailScreen> {
  late final String id = widget.supplier['id'] as String;
  late final Stream<List<Map<String, dynamic>>> _buys =
      Store.watch('sup_buys_$id', Store.col('purchases').where('supplierId', isEqualTo: id), serverSeconds: 60);
  late final Stream<List<Map<String, dynamic>>> _pays =
      Store.watch('sup_pays_$id', Store.col('supplier_payments').where('supplierId', isEqualTo: id), serverSeconds: 60);

  Future<void> _pay(Map<String, dynamic> s) async {
    final bal = nd(s['balance']);
    final v = await askNumber(context, 'دفعة للمورد ${ns(s['name'])}', label: 'المبلغ (علينا ${money(bal)})', max: bal);
    if (v == null || v <= 0) return;
    final b = Store.batch();
    b.set(Store.col('suppliers').doc(id), {'balance': FieldValue.increment(-v)}, SetOptions(merge: true));
    b.set(Store.col('supplier_payments').doc(), {
      'supplierId': id,
      'supplierName': ns(s['name']),
      'amount': v,
      'ts': Timestamp.now(),
      'by': Session.name,
    });
    b.commit();
    logAct('دفعة مورد', '${ns(s['name'])}  ${money(v)}');
    liveRefreshSoon();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: Text(ns(widget.supplier['name']))),
      body: Live(
        stream: Store.suppliers,
        builder: (context, all) {
          final s = all.firstWhere((x) => x['id'] == id, orElse: () => widget.supplier);
          final bal = nd(s['balance']);
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              Card(
                child: Padding(
                  padding: const EdgeInsets.all(14),
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      if (ns(s['phone']).isNotEmpty) Text(ns(s['phone']), textDirection: TextDirection.ltr, style: const TextStyle(fontSize: 16)),
                      if (ns(s['address']).isNotEmpty) Text(ns(s['address'])),
                      const SizedBox(height: 6),
                      Text(bal > 0.005 ? 'علينا له: ${money(bal)}' : (bal < -0.005 ? 'له عندنا: ${money(-bal)}' : 'الحساب خالص'),
                          style: TextStyle(fontSize: 20, fontWeight: FontWeight.bold, color: bal > 0.005 ? Colors.red : Colors.green)),
                      const SizedBox(height: 8),
                      Wrap(
                        spacing: 8,
                        runSpacing: 8,
                        children: [
                          FilledButton.icon(
                            onPressed: () => Navigator.push(context, MaterialPageRoute(builder: (_) => PurchaseScreen(supplier: s))),
                            icon: const Icon(Icons.add_shopping_cart),
                            label: const Text('فاتورة شراء جديدة'),
                          ),
                          if (bal > 0.005)
                            FilledButton.tonalIcon(onPressed: () => _pay(s), icon: const Icon(Icons.payments), label: const Text('تسجيل دفعة')),
                          if (ns(s['phone']).isNotEmpty)
                            OutlinedButton.icon(onPressed: () => callPhone(ns(s['phone'])), icon: const Icon(Icons.call), label: const Text('اتصال')),
                          OutlinedButton.icon(onPressed: () => editSupplier(context, s), icon: const Icon(Icons.edit), label: const Text('تعديل')),
                        ],
                      ),
                    ],
                  ),
                ),
              ),
              const Padding(padding: EdgeInsets.fromLTRB(4, 12, 4, 8), child: Text('جدول حساب المورد', style: TextStyle(fontWeight: FontWeight.bold))),
              Live(
                stream: _buys,
                builder: (context, buys) => Live(
                  stream: _pays,
                  builder: (context, pays) {
                    final rows = <(DateTime, String, double, double, Map<String, dynamic>?)>[
                      for (final b in buys) (tsOf(b), 'فاتورة ${ns(b['serial'])}', nd(b['total']), nd(b['paid']), b),
                      for (final p in pays) (tsOf(p), 'دفعة', 0.0, nd(p['amount']), null),
                    ]..sort((a, b) => a.$1.compareTo(b.$1));
                    if (rows.isEmpty) return emptyNote('لا توجد حركات');
                    var run = 0.0;
                    final cells = <DataRow>[];
                    for (final r in rows) {
                      run += r.$3 - r.$4;
                      final src = r.$5;
                      cells.add(DataRow(
                        onSelectChanged: src == null ? null : (_) => _showPurchase(src),
                        cells: [
                          DataCell(Text(fmtDt(r.$1))),
                          DataCell(Text(r.$2)),
                          DataCell(Text(r.$3 > 0 ? money(r.$3) : '-')),
                          DataCell(Text(r.$4 > 0 ? money(r.$4) : '-')),
                          DataCell(Text(money(run), style: TextStyle(fontWeight: FontWeight.bold, color: run > 0.005 ? Colors.red : Colors.green))),
                        ],
                      ));
                    }
                    return SingleChildScrollView(
                      scrollDirection: Axis.horizontal,
                      child: DataTable(
                        showCheckboxColumn: false,
                        columnSpacing: 20,
                        columns: const [
                          DataColumn(label: Text('التاريخ')),
                          DataColumn(label: Text('البيان')),
                          DataColumn(label: Text('علينا (فاتورة)'), numeric: true),
                          DataColumn(label: Text('دفعنا'), numeric: true),
                          DataColumn(label: Text('الرصيد'), numeric: true),
                        ],
                        rows: cells,
                      ),
                    );
                  },
                ),
              ),
              const SizedBox(height: 40),
            ],
          );
        },
      ),
    );
  }

  void _showPurchase(Map<String, dynamic> p) {
    final lines = ((p['lines'] ?? []) as List).cast<Map<String, dynamic>>();
    showDialog<void>(
      context: context,
      builder: (c) => AlertDialog(
        title: Text('فاتورة ${ns(p['serial'])}'),
        content: SizedBox(
          width: 420,
          child: ListView(
            shrinkWrap: true,
            children: [
              for (final l in lines)
                ListTile(
                  dense: true,
                  title: Text(ns(l['name'])),
                  subtitle: Text('${qtyStr(nd(l['qty']))} × ${money(nd(l['cost']))}'),
                  trailing: Text(money(nd(l['qty']) * nd(l['cost']))),
                ),
              const Divider(),
              Text('الإجمالي ${money(nd(p['total']))}  |  المدفوع ${money(nd(p['paid']))}'),
              Text('${ns(p['by'])}  |  ${fmtTs(p['ts'])}', style: const TextStyle(fontSize: 12)),
            ],
          ),
        ),
        actions: [TextButton(onPressed: () => Navigator.pop(c), child: const Text('تمام'))],
      ),
    );
  }
}

class PurchaseScreen extends StatefulWidget {
  final Map<String, dynamic> supplier;
  const PurchaseScreen({super.key, required this.supplier});
  @override
  State<PurchaseScreen> createState() => _PurchaseScreenState();
}

class _PurchaseScreenState extends State<PurchaseScreen> {
  final List<Map<String, dynamic>> lines = [];
  final paidC = TextEditingController();
  final noteC = TextEditingController();
  bool saving = false;

  double get total => lines.fold<double>(0, (s, l) => s + nd(l['qty']) * nd(l['cost']));

  Future<void> _addLine() async {
    final p = await pickProduct(context);
    if (p == null || !mounted) return;
    final qty = TextEditingController(text: '1');
    final cost = TextEditingController(text: nd(p['cost']) == 0 ? '' : money(nd(p['cost'])));
    final ok = await showDialog<bool>(
      context: context,
      builder: (c) => AlertDialog(
        title: Text(ns(p['name'])),
        content: Column(mainAxisSize: MainAxisSize.min, children: [
          tf('الكمية', qty, autofocus: true),
          tf('سعر الشراء (التكلفة)', cost),
        ]),
        actions: [
          TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('إلغاء')),
          FilledButton(onPressed: () => Navigator.pop(c, true), child: const Text('إضافة')),
        ],
      ),
    );
    if (ok != true) return;
    final q = parseNum(qty);
    final cs = parseNum(cost);
    if (q == null || q <= 0 || cs == null || cs < 0) return;
    setState(() => lines.add({'pid': p['id'], 'name': ns(p['name']), 'unit': ns(p['unit']), 'qty': q, 'cost': cs}));
  }

  Future<void> _save() async {
    if (saving) return;
    if (lines.isEmpty) return toast(context, 'ضيف منتجات للفاتورة');
    final tot = double.parse(total.toStringAsFixed(2));
    final pd = parseNum(paidC) ?? 0;
    if (pd < 0 || pd > tot + 0.005) return toast(context, 'المبلغ المدفوع غير صحيح');
    setState(() => saving = true);
    final b = Store.batch();
    final serial = await Store.nextSerial(b, 'buy');
    final sid = widget.supplier['id'] as String;
    b.set(Store.col('purchases').doc(), {
      'serial': serial,
      'supplierId': sid,
      'supplierName': ns(widget.supplier['name']),
      'lines': lines,
      'total': tot,
      'paid': pd,
      'note': noteC.text.trim(),
      'ts': Timestamp.now(),
      'by': Session.name,
    });
    for (final l in lines) {
      b.set(
          Store.col('products').doc(l['pid'] as String),
          {'qty': FieldValue.increment(nd(l['qty'])), 'cost': nd(l['cost']), 'updatedAt': Timestamp.now()},
          SetOptions(merge: true));
    }
    b.set(Store.col('suppliers').doc(sid), {'balance': FieldValue.increment(tot - pd)}, SetOptions(merge: true));
    try {
      await b.commit().timeout(const Duration(seconds: 6));
    } on TimeoutException {
      // أوفلاين: هيترفع لوحده
    } catch (e) {
      if (!mounted) return;
      setState(() => saving = false);
      return toast(context, 'تعذر الحفظ: $e');
    }
    logAct('فاتورة شراء', '$serial ${ns(widget.supplier['name'])} ${money(tot)}');
    liveRefreshSoon();
    if (!mounted) return;
    Navigator.pop(context);
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: Text('شراء من ${ns(widget.supplier['name'])}')),
      body: PageList(
        padding: const EdgeInsets.all(12),
        children: [
          FilledButton.icon(onPressed: _addLine, icon: const Icon(Icons.add), label: const Padding(padding: EdgeInsets.all(10), child: Text('إضافة منتج'))),
          const SizedBox(height: 8),
          if (lines.isEmpty) const Card(child: Padding(padding: EdgeInsets.all(24), child: Center(child: Text('ضيف المنتجات اللي اشتريتها')))),
          for (var i = 0; i < lines.length; i++)
            Card(
              child: ListTile(
                title: Text(ns(lines[i]['name'])),
                subtitle: Text('${qtyStr(nd(lines[i]['qty']))} ${ns(lines[i]['unit'])} × ${money(nd(lines[i]['cost']))}'),
                trailing: Row(mainAxisSize: MainAxisSize.min, children: [
                  Text(money(nd(lines[i]['qty']) * nd(lines[i]['cost'])), style: const TextStyle(fontWeight: FontWeight.bold)),
                  IconButton(icon: const Icon(Icons.close, color: Colors.red), onPressed: () => setState(() => lines.removeAt(i))),
                ]),
              ),
            ),
          const SizedBox(height: 8),
          Text('إجمالي الفاتورة: ${money(total)}', style: const TextStyle(fontSize: 20, fontWeight: FontWeight.bold)),
          const SizedBox(height: 12),
          tf('المدفوع للمورد دلوقتي', paidC),
          tf('ملاحظات', noteC, type: kText),
          FilledButton(
            onPressed: saving ? null : _save,
            child: Padding(padding: const EdgeInsets.all(12), child: Text(saving ? 'جاري الحفظ...' : 'حفظ الفاتورة وإضافة الكميات للمخزن')),
          ),
          const SizedBox(height: 40),
        ],
      ),
    );
  }
}

// ======================= الموظفين =======================

const Map<String, String> empRoles = {
  'cashier': 'كاشير',
  'driver': 'مندوب توصيل',
  'kitchen': 'مطبخ',
  'warehouse': 'مخزن',
  'worker': 'عامل',
  'manager': 'مدير',
};

class EmployeesScreen extends StatelessWidget {
  const EmployeesScreen({super.key});

  Future<void> _edit(BuildContext context, Map<String, dynamic>? e) async {
    final name = TextEditingController(text: ns(e?['name']));
    final phone = TextEditingController(text: ns(e?['phone']));
    final salary = TextEditingController(text: e == null || nd(e['salary']) == 0 ? '' : money(nd(e['salary'])));
    final pin = TextEditingController();
    var role = empRoles.containsKey(ns(e?['role'])) ? ns(e?['role']) : 'worker';
    var active = e?['active'] != false;
    final ok = await showDialog<bool>(
      context: context,
      builder: (c) => StatefulBuilder(
        builder: (c, setS) => AlertDialog(
          title: Text(e == null ? 'موظف جديد' : 'تعديل موظف'),
          content: SingleChildScrollView(
            child: Column(mainAxisSize: MainAxisSize.min, children: [
              tf('الاسم', name, type: kText),
              tf('التليفون', phone, type: kPhone),
              DropdownButtonFormField<String>(
                value: role,
                decoration: const InputDecoration(label: Text('الوظيفة'), border: OutlineInputBorder()),
                items: [for (final r in empRoles.entries) DropdownMenuItem(value: r.key, child: Text(r.value))],
                onChanged: (v) => setS(() => role = v ?? 'worker'),
              ),
              const SizedBox(height: 12),
              tf('المرتب الشهري', salary),
              tf(e == null ? 'رقم سري للحضور (اختياري)' : 'رقم سري جديد للحضور (سيبه فاضي لو مش عايز تغيّره)', pin,
                  type: TextInputType.number, obscure: true),
              SwitchListTile(title: const Text('شغال'), value: active, onChanged: (v) => setS(() => active = v)),
            ]),
          ),
          actions: [
            TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('إلغاء')),
            FilledButton(onPressed: () => Navigator.pop(c, true), child: const Text('حفظ')),
          ],
        ),
      ),
    );
    if (ok != true || name.text.trim().isEmpty) return;
    final data = <String, dynamic>{
      'name': name.text.trim(),
      'phone': phone.text.trim(),
      'role': role,
      'salary': parseNum(salary) ?? 0,
      'active': active,
    };
    if (pin.text.trim().isNotEmpty) data['pin'] = pinHash(pin.text.trim());
    if (e == null) {
      data['createdAt'] = Timestamp.now();
      Store.col('employees').doc().set(data);
    } else {
      Store.col('employees').doc(e['id'] as String).set(data, SetOptions(merge: true));
    }
    logAct(e == null ? 'إضافة موظف' : 'تعديل موظف', name.text.trim());
    liveRefreshSoon();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('الموظفين')),
      floatingActionButton: FloatingActionButton.extended(
        onPressed: () => _edit(context, null),
        icon: const Icon(Icons.person_add),
        label: const Text('موظف جديد'),
      ),
      body: Live(
        stream: Store.employees,
        builder: (context, all) {
          final list = [...all]..sort((a, b) => ns(a['name']).compareTo(ns(b['name'])));
          if (list.isEmpty) return emptyNote('لا يوجد موظفين');
          final total = list.where((e) => e['active'] != false).fold<double>(0, (s, e) => s + nd(e['salary']));
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              Padding(padding: const EdgeInsets.all(6), child: Text('إجمالي المرتبات الشهرية: ${money(total)}', style: const TextStyle(fontWeight: FontWeight.bold))),
              for (final e in list)
                Card(
                  child: ListTile(
                    leading: const CircleAvatar(child: Icon(Icons.person)),
                    title: Text('${ns(e['name'])}${e['active'] == false ? '  (موقوف)' : ''}'),
                    subtitle: Text('${empRoles[ns(e['role'])] ?? ns(e['role'])}  |  ${ns(e['phone'])}'),
                    trailing: Text(money(nd(e['salary'])), style: const TextStyle(fontWeight: FontWeight.bold)),
                    onTap: () => _edit(context, e),
                  ),
                ),
              const SizedBox(height: 60),
            ],
          );
        },
      ),
    );
  }
}

// ======================= الحضور والانصراف =======================

DateTime attTime(Map<String, dynamic> m) {
  final t = m['ts'];
  final c = m['clientTs'];
  if (t is Timestamp) return t.toDate();
  if (c is Timestamp) return c.toDate();
  return DateTime.now();
}

bool attSkewed(Map<String, dynamic> m) {
  final t = m['ts'];
  final c = m['clientTs'];
  if (t is Timestamp && c is Timestamp) {
    return t.toDate().difference(c.toDate()).abs() > const Duration(minutes: 3);
  }
  return false;
}

String hm(DateTime d) => '${_two(d.hour)}:${_two(d.minute)}';
String durStr(Duration d) => '${d.inHours}:${_two(d.inMinutes % 60)}';

Stream<List<Map<String, dynamic>>> attStream(DateTime month) {
  final b = (DateTime(month.year, month.month, 1), DateTime(month.year, month.month + 1, 1));
  return Store.watch('att:${month.year}-${month.month}', rangeQuery('attendance', b, 'clientTs'), serverSeconds: 30)
      .map((l) => [...l]..sort((a, b) => attTime(a).compareTo(attTime(b))));
}

class AttendanceScreen extends StatefulWidget {
  const AttendanceScreen({super.key});
  @override
  State<AttendanceScreen> createState() => _AttendanceScreenState();
}

class _AttendanceScreenState extends State<AttendanceScreen> {
  DateTime now = DateTime.now();
  Timer? clock;
  late final Stream<List<Map<String, dynamic>>> _att = attStream(DateTime(DateTime.now().year, DateTime.now().month, 1));

  @override
  void initState() {
    super.initState();
    clock = Timer.periodic(const Duration(seconds: 20), (_) {
      if (mounted) setState(() => now = DateTime.now());
    });
  }

  @override
  void dispose() {
    clock?.cancel();
    super.dispose();
  }

  Future<void> _punch(Map<String, dynamic> e, String type) async {
    final pin = ns(e['pin']);
    final title = '${type == 'in' ? 'تسجيل حضور' : 'تسجيل انصراف'} ${ns(e['name'])}';
    if (pin.isNotEmpty) {
      final entered = await askText(context, title, label: 'الرقم السري', secret: true);
      if (entered == null) return;
      if (pinHash(entered) != pin) {
        if (mounted) toast(context, 'الرقم السري غلط');
        return;
      }
    } else if (!await confirmDialog(context, '$title الآن؟')) {
      return;
    }
    // الوقت بيتسجل تلقائي من السيرفر، مش بيتكتب بإيد المستخدم
    Store.col('attendance').doc().set({
      'empId': e['id'],
      'empName': ns(e['name']),
      'type': type,
      'ts': FieldValue.serverTimestamp(),
      'clientTs': Timestamp.now(),
      'deviceKind': deviceKind,
      'by': Session.name,
    });
    liveRefreshSoon();
    if (!mounted) return;
    toast(context, 'تم تسجيل ${type == 'in' ? 'الحضور' : 'الانصراف'} ${ns(e['name'])} الساعة ${hm(DateTime.now())}');
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('الحضور والانصراف')),
      body: Live(
        stream: Store.employees,
        builder: (context, es) => Live(
          stream: _att,
          builder: (context, att) {
            final emps = es.where((e) => e['active'] != false).toList()..sort((a, b) => ns(a['name']).compareTo(ns(b['name'])));
            return PageList(
              padding: const EdgeInsets.all(12),
              children: [
                Card(
                  child: Padding(
                    padding: const EdgeInsets.all(16),
                    child: Column(children: [
                      Text(hm(now), style: const TextStyle(fontSize: 40, fontWeight: FontWeight.bold)),
                      Text(fmtDay(now)),
                      const SizedBox(height: 6),
                      const Text('الوقت بيتسجل تلقائي من السيرفر', style: TextStyle(fontSize: 11)),
                    ]),
                  ),
                ),
                OutlinedButton.icon(
                  onPressed: () => Navigator.push(context, MaterialPageRoute(builder: (_) => const AttendanceReportScreen())),
                  icon: const Icon(Icons.calendar_month),
                  label: const Text('سجل الحضور'),
                ),
                const SizedBox(height: 8),
                if (emps.isEmpty) const Padding(padding: EdgeInsets.all(24), child: Center(child: Text('ضيف موظفين الأول من قسم الموظفين'))),
                for (final e in emps)
                  Builder(builder: (context) {
                    final recs = att.where((r) => r['empId'] == e['id']).toList();
                    final last = recs.isEmpty ? null : recs.last;
                    final present = last != null && last['type'] == 'in';
                    return Card(
                      child: ListTile(
                        leading: CircleAvatar(child: Icon(present ? Icons.login : Icons.person)),
                        title: Text(ns(e['name'])),
                        subtitle: Text(last == null
                            ? 'مفيش تسجيل الشهر ده'
                            : (present
                                ? 'حاضر من ${fmtDt(attTime(last))}${attSkewed(last) ? '  ⚠' : ''}'
                                : 'آخر انصراف ${fmtDt(attTime(last))}${attSkewed(last) ? '  ⚠' : ''}')),
                        trailing: FilledButton(
                          onPressed: () => _punch(e, present ? 'out' : 'in'),
                          child: Text(present ? 'انصراف' : 'حضور'),
                        ),
                      ),
                    );
                  }),
                const SizedBox(height: 40),
              ],
            );
          },
        ),
      ),
    );
  }
}

class AttendanceReportScreen extends StatefulWidget {
  const AttendanceReportScreen({super.key});
  @override
  State<AttendanceReportScreen> createState() => _AttendanceReportScreenState();
}

class _AttendanceReportScreenState extends State<AttendanceReportScreen> {
  DateTime month = DateTime(DateTime.now().year, DateTime.now().month, 1);
  late Stream<List<Map<String, dynamic>>> _s = attStream(month);

  void _shift(int d) => setState(() {
        month = DateTime(month.year, month.month + d, 1);
        _s = attStream(month);
      });

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('سجل الحضور')),
      body: Live(
        stream: _s,
        builder: (context, recsAll) {
          final byEmp = <String, List<Map<String, dynamic>>>{};
          for (final r in recsAll) {
            byEmp.putIfAbsent('${r['empId']}|${r['empName']}', () => <Map<String, dynamic>>[]).add(r);
          }
          final cards = <Widget>[];
          byEmp.forEach((key, recs) {
            final name = key.split('|').skip(1).join('|');
            final lines = <String>[];
            var total = Duration.zero;
            DateTime? openIn;
            var openSkew = false;
            void addSession(DateTime? a, DateTime? b, bool skew) {
              final day = a ?? b!;
              final d = '${_two(day.month)}-${_two(day.day)}';
              if (a != null && b != null) {
                final diff = b.difference(a);
                total += diff;
                lines.add('$d   ${hm(a)} → ${hm(b)}   (${durStr(diff)})${skew ? '  ⚠' : ''}');
              } else if (a != null) {
                lines.add('$d   ${hm(a)} → (مفيش انصراف)${skew ? '  ⚠' : ''}');
              } else {
                lines.add('$d   (مفيش حضور) → ${hm(b!)}${skew ? '  ⚠' : ''}');
              }
            }

            for (final r in recs) {
              final t = attTime(r);
              final sk = attSkewed(r);
              if (r['type'] == 'in') {
                if (openIn != null) addSession(openIn, null, openSkew);
                openIn = t;
                openSkew = sk;
              } else {
                if (openIn != null) {
                  addSession(openIn, t, openSkew || sk);
                  openIn = null;
                } else {
                  addSession(null, t, sk);
                }
              }
            }
            if (openIn != null) addSession(openIn, null, openSkew);
            cards.add(Card(
              child: Padding(
                padding: const EdgeInsets.all(14),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Row(children: [
                      Expanded(child: Text(name, style: const TextStyle(fontSize: 16, fontWeight: FontWeight.bold))),
                      Text('الإجمالي: ${durStr(total)} ساعة', style: const TextStyle(fontWeight: FontWeight.bold)),
                    ]),
                    const Divider(),
                    for (final l in lines) Text(l, textDirection: TextDirection.ltr),
                  ],
                ),
              ),
            ));
          });
          return PageList(
            padding: const EdgeInsets.all(12),
            children: [
              Row(
                mainAxisAlignment: MainAxisAlignment.center,
                children: [
                  IconButton(icon: const Icon(Icons.chevron_right), onPressed: () => _shift(-1)),
                  Text('${month.year}-${_two(month.month)}', style: const TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
                  IconButton(icon: const Icon(Icons.chevron_left), onPressed: () => _shift(1)),
                ],
              ),
              if (cards.isEmpty) emptyNote('لا يوجد تسجيلات في الشهر ده') else ...cards,
              const Padding(
                padding: EdgeInsets.all(8),
                child: Text('⚠ معناها إن ساعة الجهاز كانت مختلفة عن ساعة السيرفر وقت التسجيل.', style: TextStyle(fontSize: 11)),
              ),
            ],
          );
        },
      ),
    );
  }
}

// ======================= قبض العاملين =======================

const Map<String, String> payrollKinds = {
  'salary': 'صرف مرتب',
  'advance': 'سلفة',
  'bonus': 'مكافأة / حافز',
  'deduction': 'خصم / جزاء',
};

class PayrollScreen extends StatefulWidget {
  const PayrollScreen({super.key});
  @override
  State<PayrollScreen> createState() => _PayrollScreenState();
}

class _PayrollScreenState extends State<PayrollScreen> {
  DateTime month = DateTime(DateTime.now().year, DateTime.now().month, 1);
  late Stream<List<Map<String, dynamic>>> _s = _make();

  String get monthKey => '${month.year}-${_two(month.month)}';

  Stream<List<Map<String, dynamic>>> _make() =>
      Store.watch('payroll:$monthKey', Store.col('payroll').where('month', isEqualTo: monthKey), serverSeconds: 30);

  void _shift(int d) => setState(() {
        month = DateTime(month.year, month.month + d, 1);
        _s = _make();
      });

  Future<void> _add(Map<String, dynamic> e, String kind, double suggested) async {
    final v = await askNumber(context, '${payrollKinds[kind]} - ${ns(e['name'])}',
        label: 'المبلغ', initial: suggested > 0 ? money(suggested) : '');
    if (v == null || v <= 0) return;
    if (!mounted) return;
    final note = await askText(context, 'ملاحظة (اختياري)', label: 'ملاحظة');
    if (note == null) return;
    Store.col('payroll').doc().set({
      'empId': e['id'],
      'empName': ns(e['name']),
      'kind': kind,
      'amount': v,
      'month': monthKey,
      'note': note,
      'ts': Timestamp.now(),
      'by': Session.name,
    });
    logAct(payrollKinds[kind] ?? kind, '${ns(e['name'])}  ${money(v)}');
    liveRefreshSoon();
  }

  void _history(Map<String, dynamic> e, List<Map<String, dynamic>> mine) {
    final list = [...mine]..sort((a, b) => tsOf(b).compareTo(tsOf(a)));
    showDialog<void>(
      context: context,
      builder: (c) => AlertDialog(
        title: Text('حركات ${ns(e['name'])}'),
        content: SizedBox(
          width: 420,
          child: list.isEmpty
              ? const Text('لا توجد حركات')
              : ListView(
                  shrinkWrap: true,
                  children: [
                    for (final x in list)
                      ListTile(
                        dense: true,
                        title: Text('${payrollKinds[ns(x['kind'])] ?? ns(x['kind'])}  ${money(nd(x['amount']))}'),
                        subtitle: Text('${fmtTs(x['ts'])}  |  ${ns(x['by'])}${ns(x['note']).isEmpty ? '' : '\n${ns(x['note'])}'}'),
                        trailing: Session.can({'manager'})
                            ? IconButton(
                                icon: const Icon(Icons.delete, color: Colors.red),
                                onPressed: () async {
                                  if (!await confirmDialog(c, 'مسح الحركة دي؟')) return;
                                  Store.col('payroll').doc(x['id'] as String).delete();
                                  logAct('مسح حركة قبض', ns(e['name']));
                                  liveRefreshSoon();
                                  if (c.mounted) Navigator.pop(c);
                                },
                              )
                            : null,
                      ),
                  ],
                ),
        ),
        actions: [TextButton(onPressed: () => Navigator.pop(c), child: const Text('تمام'))],
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('قبض العاملين')),
      body: Live(
        stream: Store.employees,
        builder: (context, es) => Live(
          stream: _s,
          builder: (context, rows) {
            final emps = es.where((e) => e['active'] != false).toList()..sort((a, b) => ns(a['name']).compareTo(ns(b['name'])));
            var totalDue = 0.0;
            final cards = <Widget>[];
            for (final e in emps) {
              final mine = rows.where((r) => r['empId'] == e['id']).toList();
              double sum(String k) => mine.where((r) => ns(r['kind']) == k).fold<double>(0, (s, r) => s + nd(r['amount']));
              final salary = nd(e['salary']);
              final bonus = sum('bonus');
              final ded = sum('deduction');
              final adv = sum('advance');
              final paidSal = sum('salary');
              final due = salary + bonus - ded - adv - paidSal;
              totalDue += due > 0 ? due : 0;
              cards.add(Card(
                child: Padding(
                  padding: const EdgeInsets.all(12),
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Row(children: [
                        Expanded(child: Text(ns(e['name']), style: const TextStyle(fontSize: 16, fontWeight: FontWeight.bold))),
                        Text(empRoles[ns(e['role'])] ?? '', style: const TextStyle(fontSize: 12)),
                      ]),
                      Text('المرتب ${money(salary)}  |  مكافآت ${money(bonus)}  |  خصومات ${money(ded)}', style: const TextStyle(fontSize: 12)),
                      Text('سلف ${money(adv)}  |  اتصرف ${money(paidSal)}', style: const TextStyle(fontSize: 12)),
                      Text('المتبقي له: ${money(due)}',
                          style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold, color: due > 0.005 ? Colors.orange : Colors.green)),
                      const SizedBox(height: 6),
                      Wrap(
                        spacing: 8,
                        runSpacing: 6,
                        children: [
                          FilledButton(onPressed: () => _add(e, 'salary', due > 0 ? due : 0), child: const Text('صرف مرتب')),
                          OutlinedButton(onPressed: () => _add(e, 'advance', 0), child: const Text('سلفة')),
                          OutlinedButton(onPressed: () => _add(e, 'bonus', 0), child: const Text('مكافأة')),
                          OutlinedButton(onPressed: () => _add(e, 'deduction', 0), child: const Text('خصم')),
                          TextButton(onPressed: () => _history(e, mine), child: const Text('الحركات')),
                        ],
                      ),
                    ],
                  ),
                ),
              ));
            }
            return PageList(
              padding: const EdgeInsets.all(12),
              children: [
                Row(
                  mainAxisAlignment: MainAxisAlignment.center,
                  children: [
                    IconButton(icon: const Icon(Icons.chevron_right), onPressed: () => _shift(-1)),
                    Text(monthKey, style: const TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
                    IconButton(icon: const Icon(Icons.chevron_left), onPressed: () => _shift(1)),
                  ],
                ),
                Center(child: Text('إجمالي المتبقي للعاملين: ${money(totalDue)}', style: const TextStyle(fontWeight: FontWeight.bold))),
                const SizedBox(height: 8),
                if (emps.isEmpty) emptyNote('ضيف موظفين من قسم الموظفين') else ...cards,
                const SizedBox(height: 40),
              ],
            );
          },
        ),
      ),
    );
  }
}

// ======================= مصاريف المحل =======================

const List<String> expenseCats = ['إيجار', 'كهرباء', 'مياه', 'غاز', 'إنترنت وتليفون', 'صيانة', 'نظافة', 'مواصلات', 'بضاعة تالفة', 'أخرى'];

class ExpensesScreen extends StatefulWidget {
  const ExpensesScreen({super.key});
  @override
  State<ExpensesScreen> createState() => _ExpensesScreenState();
}

class _ExpensesScreenState extends State<ExpensesScreen> {
  String period = 'month';
  DateTimeRange? range;
  late Stream<List<Map<String, dynamic>>> _s = _make();

  Stream<List<Map<String, dynamic>>> _make() {
    final b = boundsOf(period, range);
    return Store.watch('expenses:${b.$1.millisecondsSinceEpoch}:${b.$2.millisecondsSinceEpoch}', rangeQuery('expenses', b), serverSeconds: 30);
  }

  Future<void> _add() async {
    final title = TextEditingController();
    final amount = TextEditingController();
    final note = TextEditingController();
    var cat = expenseCats.first;
    var pay = 'cash';
    final ok = await showDialog<bool>(
      context: context,
      builder: (c) => StatefulBuilder(
        builder: (c, setS) => AlertDialog(
          title: const Text('مصروف جديد'),
          content: SingleChildScrollView(
            child: Column(mainAxisSize: MainAxisSize.min, children: [
              DropdownButtonFormField<String>(
                value: cat,
                decoration: const InputDecoration(label: Text('النوع'), border: OutlineInputBorder()),
                items: [for (final e in expenseCats) DropdownMenuItem(value: e, child: Text(e))],
                onChanged: (v) => setS(() => cat = v ?? expenseCats.first),
              ),
              const SizedBox(height: 12),
              tf('البيان (اختياري)', title, type: kText),
              tf('المبلغ', amount, autofocus: true),
              DropdownButtonFormField<String>(
                value: pay,
                decoration: const InputDecoration(label: Text('اتدفع من'), border: OutlineInputBorder()),
                items: const [
                  DropdownMenuItem(value: 'cash', child: Text('درج الكاش')),
                  DropdownMenuItem(value: 'other', child: Text('حساب تاني / بنك')),
                ],
                onChanged: (v) => setS(() => pay = v ?? 'cash'),
              ),
              const SizedBox(height: 12),
              tf('ملاحظات', note, type: kText),
            ]),
          ),
          actions: [
            TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('إلغاء')),
            FilledButton(onPressed: () => Navigator.pop(c, true), child: const Text('حفظ')),
          ],
        ),
      ),
    );
    if (ok != true) return;
    final v = parseNum(amount);
    if (v == null || v <= 0) return;
    Store.col('expenses').doc().set({
      'category': cat,
      'title': title.text.trim(),
      'amount': v,
      'payMethod': pay,
      'note': note.text.trim(),
      'ts': Timestamp.now(),
      'by': Session.name,
    });
    logAct('مصروف', '$cat ${money(v)}');
    liveRefreshSoon();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('مصاريف المحل')),
      floatingActionButton: FloatingActionButton.extended(onPressed: _add, icon: const Icon(Icons.add), label: const Text('مصروف')),
      body: Column(
        children: [
          Padding(
            padding: const EdgeInsets.all(12),
            child: RangeBar(
              period: period,
              range: range,
              onChanged: (p, r) => setState(() {
                period = p;
                range = r;
                _s = _make();
              }),
            ),
          ),
          Expanded(
            child: Live(
              stream: _s,
              builder: (context, rows) {
                final list = [...rows]..sort((a, b) => tsOf(b).compareTo(tsOf(a)));
                final total = list.fold<double>(0, (s, x) => s + nd(x['amount']));
                final byCat = <String, double>{};
                for (final x in list) {
                  byCat[ns(x['category'])] = (byCat[ns(x['category'])] ?? 0) + nd(x['amount']);
                }
                return PageList(
                  padding: const EdgeInsets.fromLTRB(12, 0, 12, 90),
                  children: [
                    Card(
                      child: Padding(
                        padding: const EdgeInsets.all(12),
                        child: Column(
                          crossAxisAlignment: CrossAxisAlignment.start,
                          children: [
                            Text('إجمالي المصاريف: ${money(total)} ${AppSettings.currency}', style: const TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
                            if (byCat.isNotEmpty) Text(byCat.entries.map((e) => '${e.key}: ${money(e.value)}').join('   |   '), style: const TextStyle(fontSize: 12)),
                          ],
                        ),
                      ),
                    ),
                    if (list.isEmpty) emptyNote('لا يوجد مصاريف'),
                    for (final x in list)
                      Card(
                        child: ListTile(
                          title: Text('${ns(x['category'])}${ns(x['title']).isEmpty ? '' : ' - ${ns(x['title'])}'}'),
                          subtitle: Text('${fmtTs(x['ts'])}  |  ${ns(x['by'])}${ns(x['note']).isEmpty ? '' : '\n${ns(x['note'])}'}'),
                          trailing: Row(mainAxisSize: MainAxisSize.min, children: [
                            Text(money(nd(x['amount'])), style: const TextStyle(fontWeight: FontWeight.bold, fontSize: 16)),
                            if (Session.can({'manager'}))
                              IconButton(
                                icon: const Icon(Icons.delete, color: Colors.red),
                                onPressed: () async {
                                  if (!await confirmDialog(context, 'مسح المصروف ده؟')) return;
                                  Store.col('expenses').doc(x['id'] as String).delete();
                                  logAct('مسح مصروف', '${ns(x['category'])} ${money(nd(x['amount']))}');
                                  liveRefreshSoon();
                                },
                              ),
                          ]),
                        ),
                      ),
                  ],
                );
              },
            ),
          ),
        ],
      ),
    );
  }
}

// ======================= الوردية =======================

class ShiftScreen extends StatefulWidget {
  const ShiftScreen({super.key});
  @override
  State<ShiftScreen> createState() => _ShiftScreenState();
}

class _ShiftScreenState extends State<ShiftScreen> {
  late final Stream<List<Map<String, dynamic>>> _open =
      Store.watch('shift_open', Store.col('shifts').where('open', isEqualTo: true), serverSeconds: 20);
  late final Stream<List<Map<String, dynamic>>> _hist =
      Store.watch('shift_hist', Store.col('shifts').where('open', isEqualTo: false), serverSeconds: 60);

  Future<void> _start() async {
    final v = await askNumber(context, 'فتح وردية', label: 'الكاش الموجود في الدرج دلوقتي', initial: '0');
    if (v == null) return;
    Store.col('shifts').doc().set({
      'open': true,
      'openedAt': Timestamp.now(),
      'openedBy': Session.name,
      'openingCash': v,
    });
    logAct('فتح وردية', money(v));
    liveRefreshSoon();
  }

  Future<void> _close(Map<String, dynamic> shift, double expected, double cashSales, double cardSales, double otherSales, double expenses) async {
    final v = await askNumber(context, 'قفل الوردية', label: 'الكاش الفعلي في الدرج (المتوقع ${money(expected)})');
    if (v == null) return;
    final diff = v - expected;
    Store.col('shifts').doc(shift['id'] as String).set({
      'open': false,
      'closedAt': Timestamp.now(),
      'closedBy': Session.name,
      'closingCash': v,
      'expectedCash': expected,
      'diff': diff,
      'cashSales': cashSales,
      'cardSales': cardSales,
      'otherSales': otherSales,
      'cashExpenses': expenses,
    }, SetOptions(merge: true));
    logAct('قفل وردية', 'الفرق ${money(diff)}');
    liveRefreshSoon();
    if (!mounted) return;
    toast(context, diff.abs() < 0.005 ? 'الدرج مظبوط ✓' : (diff > 0 ? 'زيادة ${money(diff)}' : 'عجز ${money(-diff)}'));
  }

  Widget _openShift(Map<String, dynamic> s) {
    final from = tsOf(s, 'openedAt');
    final to = DateTime.now().add(const Duration(days: 1));
    final salesStream = Store.watch('shift_sales_${s['id']}', rangeQuery('sales', (from, to)), serverSeconds: 20);
    final expStream = Store.watch('shift_exp_${s['id']}', rangeQuery('expenses', (from, to)), serverSeconds: 30);
    return Live(
      stream: salesStream,
      builder: (context, sales) => Live(
        stream: expStream,
        builder: (context, exps) {
          final valid = sales.where((x) => x['returned'] != true && x['canceled'] != true).toList();
          double sumBy(bool Function(Map<String, dynamic>) f) => valid.where(f).fold<double>(0, (a, x) => a + nd(x['paid']));
          final cashSales = sumBy((x) => ns(x['payMethod']) == 'cash');
          final cardSales = sumBy((x) => ns(x['payMethod']) == 'card');
          final otherSales = sumBy((x) => ns(x['payMethod']) != 'cash' && ns(x['payMethod']) != 'card');
          final cashExp = exps.where((x) => ns(x['payMethod']) == 'cash').fold<double>(0, (a, x) => a + nd(x['amount']));
          final opening = nd(s['openingCash']);
          final expected = opening + cashSales - cashExp;
          return Card(
            child: Padding(
              padding: const EdgeInsets.all(14),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text('وردية مفتوحة منذ ${fmtDt(from)} (${ns(s['openedBy'])})', style: const TextStyle(fontWeight: FontWeight.bold)),
                  const Divider(),
                  Text('كاش افتتاحي: ${money(opening)}'),
                  Text('مبيعات كاش: ${money(cashSales)}'),
                  Text('مبيعات فيزا: ${money(cardSales)}'),
                  Text('مبيعات محفظة/أخرى: ${money(otherSales)}'),
                  Text('مصاريف كاش: ${money(cashExp)}'),
                  const SizedBox(height: 6),
                  Text('الكاش المتوقع في الدرج: ${money(expected)}', style: const TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
                  const SizedBox(height: 10),
                  FilledButton.icon(
                    onPressed: () => _close(s, expected, cashSales, cardSales, otherSales, cashExp),
                    icon: const Icon(Icons.lock),
                    label: const Padding(padding: EdgeInsets.all(10), child: Text('قفل الوردية')),
                  ),
                ],
              ),
            ),
          );
        },
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('الوردية')),
      body: Live(
        stream: _open,
        builder: (context, open) => PageList(
          padding: const EdgeInsets.all(12),
          children: [
            if (open.isEmpty)
              Card(
                child: Padding(
                  padding: const EdgeInsets.all(18),
                  child: Column(children: [
                    const Text('مفيش وردية مفتوحة'),
                    const SizedBox(height: 10),
                    FilledButton.icon(onPressed: _start, icon: const Icon(Icons.lock_open), label: const Text('فتح وردية جديدة')),
                  ]),
                ),
              )
            else
              _openShift(open.first),
            const Padding(padding: EdgeInsets.fromLTRB(4, 16, 4, 8), child: Text('الورديات السابقة', style: TextStyle(fontWeight: FontWeight.bold))),
            Live(
              stream: _hist,
              builder: (context, rows) {
                final list = [...rows]..sort((a, b) => tsOf(b, 'closedAt').compareTo(tsOf(a, 'closedAt')));
                if (list.isEmpty) return emptyNote('لا يوجد ورديات سابقة');
                return Column(
                  children: [
                    for (final x in list.take(30))
                      Card(
                        child: ListTile(
                          title: Text('${fmtTs(x['openedAt'])}  ←  ${fmtTs(x['closedAt'])}'),
                          subtitle: Text('${ns(x['openedBy'])}  |  كاش ${money(nd(x['cashSales']))}  |  فيزا ${money(nd(x['cardSales']))}  |  مصاريف ${money(nd(x['cashExpenses']))}'),
                          trailing: Text(
                            nd(x['diff']).abs() < 0.005 ? 'مظبوط' : (nd(x['diff']) > 0 ? '+${money(nd(x['diff']))}' : money(nd(x['diff']))),
                            style: TextStyle(fontWeight: FontWeight.bold, color: nd(x['diff']).abs() < 0.005 ? Colors.green : Colors.red),
                          ),
                        ),
                      ),
                  ],
                );
              },
            ),
            const SizedBox(height: 40),
          ],
        ),
      ),
    );
  }
}

// ======================= التقارير =======================

class ReportsScreen extends StatefulWidget {
  const ReportsScreen({super.key});
  @override
  State<ReportsScreen> createState() => _ReportsScreenState();
}

class _ReportsScreenState extends State<ReportsScreen> {
  String period = 'today';
  DateTimeRange? range;
  final List<StreamSubscription<List<Map<String, dynamic>>>> _subs = [];
  List<Map<String, dynamic>> sales = [];
  List<Map<String, dynamic>> expenses = [];
  List<Map<String, dynamic>> payroll = [];
  List<Map<String, dynamic>> purchases = [];
  bool loaded = false;

  @override
  void initState() {
    super.initState();
    _subscribe();
  }

  @override
  void dispose() {
    for (final s in _subs) {
      s.cancel();
    }
    super.dispose();
  }

  void _subscribe() {
    for (final s in _subs) {
      s.cancel();
    }
    _subs.clear();
    loaded = false;
    final b = boundsOf(period, range);
    final k = '${b.$1.millisecondsSinceEpoch}:${b.$2.millisecondsSinceEpoch}';
    _subs.add(Store.watch('rep_sales:$k', rangeQuery('sales', b), serverSeconds: 30).listen((l) {
      if (mounted) {
        setState(() {
          sales = l;
          loaded = true;
        });
      }
    }));
    _subs.add(Store.watch('rep_exp:$k', rangeQuery('expenses', b), serverSeconds: 60).listen((l) {
      if (mounted) setState(() => expenses = l);
    }));
    _subs.add(Store.watch('rep_pay:$k', rangeQuery('payroll', b), serverSeconds: 60).listen((l) {
      if (mounted) setState(() => payroll = l);
    }));
    _subs.add(Store.watch('rep_buy:$k', rangeQuery('purchases', b), serverSeconds: 60).listen((l) {
      if (mounted) setState(() => purchases = l);
    }));
  }

  double _sum(Iterable<Map<String, dynamic>> l, String k) => l.fold<double>(0, (a, x) => a + nd(x[k]));

  Widget _kv(String k, String v, {bool bold = false, Color? color, double size = 14}) => Padding(
        padding: const EdgeInsets.symmetric(vertical: 3),
        child: Row(children: [
          Expanded(child: Text(k, style: TextStyle(fontSize: size, fontWeight: bold ? FontWeight.bold : FontWeight.normal))),
          Text(v, style: TextStyle(fontSize: size, fontWeight: bold ? FontWeight.bold : FontWeight.normal, color: color)),
        ]),
      );

  Widget _section(String title, List<Widget> children) => Card(
        child: Padding(
          padding: const EdgeInsets.all(14),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.stretch,
            children: [
              Text(title, style: const TextStyle(fontSize: 16, fontWeight: FontWeight.bold)),
              const Divider(),
              ...children,
            ],
          ),
        ),
      );

  @override
  Widget build(BuildContext context) {
    final cur = AppSettings.currency;
    final valid = sales.where((s) => s['returned'] != true && s['canceled'] != true).toList();
    final returned = sales.where((s) => s['returned'] == true).toList();
    final total = _sum(valid, 'total');
    final subtotal = _sum(valid, 'subtotal');
    final disc = _sum(valid, 'discount');
    final vat = _sum(valid, 'vat');
    final fees = _sum(valid, 'deliveryFee');
    final cost = _sum(valid, 'cost');
    final profit = subtotal - disc - cost;
    final exp = _sum(expenses, 'amount');
    final payOut = payroll.where((r) => ns(r['kind']) == 'advance' || ns(r['kind']) == 'salary').fold<double>(0, (a, x) => a + nd(x['amount']));
    final net = profit - exp - payOut;
    final unpaid = valid.fold<double>(0, (a, x) => a + (nd(x['total']) - nd(x['paid'])));

    final byPay = <String, double>{};
    final byCashier = <String, double>{};
    final byCashierN = <String, int>{};
    final byProduct = <String, double>{};
    final byProductQty = <String, double>{};
    var deliveries = 0;
    for (final s in valid) {
      byPay[ns(s['payMethod'])] = (byPay[ns(s['payMethod'])] ?? 0) + nd(s['total']);
      final c = ns(s['by']);
      byCashier[c] = (byCashier[c] ?? 0) + nd(s['total']);
      byCashierN[c] = (byCashierN[c] ?? 0) + 1;
      if (ns(s['type']) == 'delivery') deliveries++;
      for (final l in ((s['lines'] ?? []) as List).cast<Map<String, dynamic>>()) {
        final n = ns(l['name']);
        byProduct[n] = (byProduct[n] ?? 0) + nd(l['qty']) * nd(l['price']);
        byProductQty[n] = (byProductQty[n] ?? 0) + nd(l['qty']);
      }
    }
    final top = byProduct.entries.toList()..sort((a, b) => b.value.compareTo(a.value));
    final topMax = top.isEmpty ? 1.0 : top.first.value;

    return Scaffold(
      appBar: AppBar(title: const Text('التقارير')),
      body: PageList(
        padding: const EdgeInsets.all(12),
        children: [
          RangeBar(
            period: period,
            range: range,
            onChanged: (p, r) {
              setState(() {
                period = p;
                range = r;
              });
              _subscribe();
            },
          ),
          const SizedBox(height: 10),
          if (!loaded)
            const Padding(padding: EdgeInsets.all(30), child: Center(child: CircularProgressIndicator()))
          else ...[
            _section('المبيعات', [
              _kv('عدد الفواتير', '${valid.length}'),
              _kv('إجمالي المبيعات', '${money(total)} $cur', bold: true, size: 18),
              _kv('متوسط الفاتورة', valid.isEmpty ? '-' : money(total / valid.length)),
              _kv('خصومات', money(disc)),
              if (vat > 0) _kv('ضريبة', money(vat)),
              _kv('رسوم توصيل ($deliveries طلب)', money(fees)),
              _kv('مرتجعات', '${returned.length} فاتورة  (${money(_sum(returned, 'total'))})'),
              _kv('متبقي لم يُحصّل (آجل / عند الاستلام)', money(unpaid), color: unpaid > 0.005 ? Colors.red : null),
            ]),
            _section('الأرباح', [
              _kv('مبيعات المنتجات بعد الخصم', money(subtotal - disc)),
              _kv('تكلفة البضاعة المباعة', money(cost)),
              _kv('مجمل الربح', money(profit), bold: true, color: profit >= 0 ? Colors.green : Colors.red),
              _kv('مصاريف المحل', money(exp)),
              _kv('قبض العاملين (سلف + مرتبات)', money(payOut)),
              const Divider(),
              _kv('صافي الربح', '${money(net)} $cur', bold: true, size: 18, color: net >= 0 ? Colors.green : Colors.red),
            ]),
            if (byPay.isNotEmpty)
              _section('طرق الدفع', [for (final e in byPay.entries) _kv(payNames[e.key] ?? e.key, money(e.value))]),
            if (byCashier.isNotEmpty)
              _section('حسب الكاشير', [
                for (final e in byCashier.entries) _kv('${e.key}  (${byCashierN[e.key]} فاتورة)', money(e.value)),
              ]),
            if (top.isNotEmpty)
              _section('الأكثر مبيعاً', [
                for (final e in top.take(10))
                  Padding(
                    padding: const EdgeInsets.symmetric(vertical: 4),
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        Row(children: [
                          Expanded(child: Text(e.key)),
                          Text('${qtyStr(byProductQty[e.key] ?? 0)}  |  ${money(e.value)}', style: const TextStyle(fontSize: 12)),
                        ]),
                        LinearProgressIndicator(value: e.value / topMax, minHeight: 6),
                      ],
                    ),
                  ),
              ]),
            _section('مشتريات الموردين في الفترة', [
              _kv('عدد الفواتير', '${purchases.length}'),
              _kv('الإجمالي', money(_sum(purchases, 'total'))),
              _kv('المدفوع', money(_sum(purchases, 'paid'))),
            ]),
          ],
          const _BalanceCards(),
          const SizedBox(height: 40),
        ],
      ),
    );
  }
}

/// ديون العملاء، ديون الموردين، وقيمة المخزن (بتتحدث لحظياً)
class _BalanceCards extends StatelessWidget {
  const _BalanceCards();

  @override
  Widget build(BuildContext context) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(14),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            const Text('الوضع الحالي', style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold)),
            const Divider(),
            Live(
              stream: Store.customers,
              builder: (c, all) {
                final debts = all.fold<double>(0, (s, x) => s + (nd(x['balance']) > 0 ? nd(x['balance']) : 0));
                return Padding(
                  padding: const EdgeInsets.symmetric(vertical: 3),
                  child: Row(children: [const Expanded(child: Text('مديونيات العملاء (لنا)')), Text(money(debts), style: const TextStyle(fontWeight: FontWeight.bold))]),
                );
              },
            ),
            Live(
              stream: Store.suppliers,
              builder: (c, all) {
                final debts = all.fold<double>(0, (s, x) => s + (nd(x['balance']) > 0 ? nd(x['balance']) : 0));
                return Padding(
                  padding: const EdgeInsets.symmetric(vertical: 3),
                  child: Row(children: [const Expanded(child: Text('مستحقات الموردين (علينا)')), Text(money(debts), style: const TextStyle(fontWeight: FontWeight.bold))]),
                );
              },
            ),
            Live(
              stream: Store.products,
              builder: (c, all) {
                final act = all.where((p) => p['active'] != false).toList();
                final byCost = act.fold<double>(0, (s, p) => s + nd(p['qty']) * nd(p['cost']));
                final bySell = act.fold<double>(0, (s, p) => s + nd(p['qty']) * nd(p['price']));
                return Column(children: [
                  Padding(
                    padding: const EdgeInsets.symmetric(vertical: 3),
                    child: Row(children: [const Expanded(child: Text('قيمة المخزن بالتكلفة')), Text(money(byCost), style: const TextStyle(fontWeight: FontWeight.bold))]),
                  ),
                  Padding(
                    padding: const EdgeInsets.symmetric(vertical: 3),
                    child: Row(children: [const Expanded(child: Text('قيمة المخزن بسعر البيع')), Text(money(bySell), style: const TextStyle(fontWeight: FontWeight.bold))]),
                  ),
                  Padding(
                    padding: const EdgeInsets.symmetric(vertical: 3),
                    child: Row(children: [
                      const Expanded(child: Text('منتجات ناقصة')),
                      Text('${act.where(_isLow).length}', style: const TextStyle(fontWeight: FontWeight.bold)),
                    ]),
                  ),
                ]);
              },
            ),
          ],
        ),
      ),
    );
  }
}
