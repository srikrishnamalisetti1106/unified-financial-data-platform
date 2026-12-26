"""Validate the six CSVs produced by generate_payments.py --all using Python 3.9+.
Run: python3 src/data_quality/validate_synthetic_data.py --src data/synthetic_v2 --out reports/run1
Choose a fresh output directory. Exit 0 = usable, 1 = quarantined rows,
2 = invalid input or file error. Warnings preserve rows for reconciliation.
Validates a complete snapshot, not an incremental batch or as-of replay.
"""
import argparse
import csv
import re
import sys
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

# First column is the unique row key. Other IDs may legitimately repeat.
FIELDS = {
    'orders': ('order_id merchant_id customer_id provider order_amount_cents '
               'discount_amount_cents currency order_status ordered_at available_at'),
    'payments': ('payment_id order_id merchant_id customer_id provider gateway_transaction_id '
                 'amount_cents currency attempted_at available_at payment_status paid_at '
                 'callback_received_at status_available_at'),
    'gateway_transactions': ('gateway_transaction_id provider payment_id order_id transaction_type '
                             'original_capture_id event_id gateway_status amount_cents currency '
                             'processed_at available_at'),
    'settlements': ('settlement_line_id batch_id provider gateway_transaction_id payment_id '
                    'settled_at available_at gross_cents fee_cents net_amount_cents currency'),
    'refunds_chargebacks': ('event_id payment_id provider original_capture_id gateway_transaction_id '
                            'event_type event_at available_at amount_cents currency status'),
    'ledger': ('ledger_entry_id journal_id source_reference payment_id entry_type '
               'account_code side amount_cents currency posted_at available_at'),
}
OPTIONAL = {
    'payments': {'callback_received_at', 'paid_at', 'gateway_transaction_id', 'status_available_at'},
    'gateway_transactions': {'payment_id', 'event_id', 'original_capture_id'},
}
ALLOWED = {
    'currency': {'USD'},
    'order_status': {'placed', 'created', 'paid', 'cancelled', 'pending'},
    'payment_status': {'captured','declined','pending'},
    'transaction_type': {'charge', 'refund', 'chargeback'},
    'event_type': {'refund','chargeback'},
    'entry_type': {'capture', 'settlement', 'fee', 'refund', 'chargeback'},
    'side': {'debit', 'credit'},
}
EVENT = {
    'orders': 'ordered_at',
    'payments': 'attempted_at',
    'gateway_transactions': 'processed_at',
    'settlements': 'settled_at',
    'refunds_chargebacks': 'event_at',
    'ledger': 'posted_at',
}
LEDGER_SOURCES = {
    'capture': 'gateway_transactions',
    'settlement': 'settlements',
    'fee': 'settlements',
    'refund': 'refunds_chargebacks',
    'chargeback': 'refunds_chargebacks',
}


def read(path, fields):
    with path.open(encoding='utf-8-sig', newline='') as f:
        reader = csv.reader(f, strict=True)
        header = next(reader, [])
        missing = sorted(set(fields) - set(header))
        if missing or len(header) != len(set(header)) or '' in header:
            raise ValueError(f'{path}: check duplicate/blank headers or missing fields {missing}')
        yield header
        yield from reader


def errors(name, row, fields):
    problems = []
    times, amounts = {}, {}
    for k, value in row.items():
        if not value.strip():
            if k in fields and k not in OPTIONAL.get(name, set()):
                problems.append('missing ' + k)
            continue
        if k in ALLOWED and value not in ALLOWED[k]:
            problems.append('invalid ' + k)
        if k.endswith('_cents'):
            if not re.fullmatch(r'-?[0-9]{1,18}', value):
                problems.append('invalid integer ' + k)
                continue
            amounts[k] = int(value)
            if amounts[k] < 0:
                problems.append('negative ' + k)
        if k.endswith('_at'):
            try:
                t = datetime.fromisoformat(value.replace('Z', '+00:00'))
                if t.utcoffset() != timedelta(0):
                    raise ValueError
                times[k] = t
            except ValueError:
                problems.append('invalid UTC ' + k)
    if problems:
        return problems
    event = times[EVENT[name]]
    if times['available_at'] < event:
        problems.append('available before event')
    if name == 'orders':
        due = amounts['order_amount_cents'] - amounts['discount_amount_cents']
        if due < 0 or ('amount_due_cents' in row and amounts.get('amount_due_cents') != due):
            problems.append('invalid order arithmetic')
    elif name == 'payments':
        if 'status' in row and row['status'] != row['payment_status']:
            problems.append('inconsistent status aliases')
        if row['payment_status'] != 'pending' and 'status_available_at' not in times:
            problems.append('final status without outcome time')
        if row['payment_status'] == 'captured' and 'paid_at' not in times:
            problems.append('captured payment without paid_at')
        for field in ('paid_at', 'callback_received_at', 'status_available_at'):
            if field in times and times[field] < event:
                problems.append(field + ' before attempt')
    elif name == 'gateway_transactions':
        if row['transaction_type'] == 'charge':
            valid = {'captured', 'declined', 'pending'}
        else:
            valid = {'succeeded', 'failed', 'pending'}
        if row['gateway_status'] not in valid:
            problems.append('invalid gateway_status for transaction_type')
    elif name == 'settlements':
        if 'net_cents' in row and amounts.get('net_cents') != amounts['net_amount_cents']:
            problems.append('inconsistent net aliases')
    elif name == 'refunds_chargebacks' and row['status'] not in {'completed','pending','failed'}:
        problems.append('invalid reversal status')
    return problems


def references(name, r):
    if name in {'payments', 'gateway_transactions'}:
        yield 'order_id', 'orders'
    if name not in {'orders', 'payments'}:
        yield 'payment_id', 'payments'
    if name == 'payments' and (r['gateway_transaction_id'] or r['payment_status'] != 'pending'):
        yield 'gateway_transaction_id', 'gateway_transactions'
    if name in {'settlements', 'refunds_chargebacks'}:
        yield 'gateway_transaction_id', 'gateway_transactions'
    if name == 'gateway_transactions' and r['transaction_type'] != 'charge':
        yield 'event_id', 'refunds_chargebacks'
        yield 'original_capture_id', 'gateway_transactions'
    if name == 'refunds_chargebacks':
        yield 'original_capture_id', 'gateway_transactions'
    if name == 'ledger':
        yield 'source_reference', LEDGER_SOURCES[r['entry_type']]


def validate(src, root):
    for folder in ('accepted','quarantine'):
        (root / folder).mkdir()
    keys = {}
    counts = {}
    for name, spec in FIELDS.items():
        fields = spec.split()
        path = src / (name+'.csv')
        records = read(path,fields)
        header = next(records)
        index = header.index(fields[0])
        freq = Counter(record[index] for record in records if len(record)==len(header))
        keys[name] = set()
        counts[name] = Counter()
        c = counts[name]
        records = read(path,fields)
        next(records)
        with (root/'accepted'/path.name).open('w',newline='') as good, (root/'quarantine'/path.name).open('w',newline='') as bad:
            ok, reject = csv.writer(good), csv.writer(bad)
            ok.writerow(header)
            reject.writerow(['source_record','reason',*header])
            for number, record in enumerate(records,2):
                c['rows'] += 1
                if len(record) != len(header):
                    issues = ['wrong field count']
                else:
                    issues = errors(name,dict(zip(header,record)),fields)
                    if record[index] and freq[record[index]] > 1:
                        issues.append('duplicate '+fields[0])
                if issues:
                    reject.writerow([number,' | '.join(issues),*record])
                    c['quarantined'] += 1
                else:
                    ok.writerow(record)
                    keys[name].add(record[index])
                    c['accepted'] += 1
        if not c['rows'] and name in {'orders','payments','gateway_transactions'}:
            raise ValueError(f'{name}: empty core source for full snapshot')

    with (root/'warnings.csv').open('w',newline='') as f:
        log = csv.writer(f)
        log.writerow(['source','row_id','field','value','reason'])
        for name,spec in FIELDS.items():
            with (root/'accepted'/(name+'.csv')).open(newline='') as data:
                for r in csv.DictReader(data):
                    def warn(field,reason):
                        log.writerow([name,r[spec.split()[0]],field,r[field],reason])
                        counts[name]['warnings'] += 1
                    for field,target in references(name,r):
                        if r[field] not in keys[target]:
                            warn(field,'reference unavailable in '+target)
                    if name=='payments' and not r['callback_received_at']:
                        warn('callback_received_at','callback absent in snapshot')
                    if name == 'settlements':
                        # Net is the actual payout. Keep discrepancies for reconciliation.
                        expected = int(r['gross_cents']) - int(r['fee_cents'])
                        difference = expected - int(r['net_amount_cents'])
                        if difference:
                            kind = 'shortfall' if difference > 0 else 'overpayment'
                            warn('net_amount_cents', f'settlement {kind} of {abs(difference)} cents')
    with (root/'summary.csv').open('w',newline='') as f:
        summary = csv.writer(f)
        columns = ['rows','accepted','quarantined','warnings']
        summary.writerow(['source',*columns])
        print(f"{'source':23} {'rows':>8} {'accepted':>9} {'rejected':>9} {'warnings':>9}")
        for name,c in counts.items():
            values = [c[k] for k in columns]
            summary.writerow([name,*values])
            print(f'{name:23} ' + ' '.join(f'{n:9}' for n in values))
    return int(any(c['quarantined'] for c in counts.values()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    default_src = Path('data/synthetic_v2')
    if not default_src.is_dir():
        default_src = Path('data/synthetic')
    parser.add_argument('--src', type=Path, default=default_src,
                        help='Six-source input directory (default: %(default)s)')
    parser.add_argument('--out',type=Path,required=True)
    args = parser.parse_args()
    if args.out.exists():
        parser.error('Use a new output directory to preserve previous results')
    try:
        args.out.parent.mkdir(parents=True,exist_ok=True)
        with TemporaryDirectory(dir=args.out.parent) as tmp:
            folder = Path(tmp)/'run'
            folder.mkdir()
            code = validate(args.src,folder)
            folder.rename(args.out)
            return code
    except (OSError,ValueError,csv.Error) as exc:
        print('Validation stopped:',exc,file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
