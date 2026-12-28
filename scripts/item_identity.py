"""Stable Warframe.market item identity checks and safe historical slug migration."""
from pathlib import Path
from history_files import json_bytes, read_json, replace_documents, valid_slug


def english_name(item):
    i18n = item.get('i18n') or {}
    return str(((i18n.get('en') or {}).get('name')) or item.get('en') or
               item.get('name') or item.get('item_name') or '').strip()


def _name_key(name):
    return str(name or '').strip().casefold()


def validate_current_items(items, minimum=1500):
    if len(items) < minimum:
        raise ValueError('WM item manifest below minimum count: %d' % len(items))
    if any(not isinstance(item, dict) for item in items):
        raise ValueError('WM item manifest has malformed rows')
    ids = [str(item.get('id') or '') for item in items]
    slugs = [item.get('slug') for item in items]
    if any(not value for value in ids) or len(set(ids)) != len(ids):
        raise ValueError('WM item manifest has missing or duplicate stable ids')
    if any(not valid_slug(value) for value in slugs) or len(set(slugs)) != len(slugs):
        raise ValueError('WM item manifest has malformed or duplicate slugs')
    for item in items:
        rank_limit(item)


def rank_limit(item):
    value = item.get("maxRank")
    if value is None:
        return 0
    if type(value) is not int or value < 0:
        raise ValueError("Invalid catalog rank limit")
    return value


def rank_changes(previous_meta, previous_ids, current_items):
    """Report changes under the same identity, even across a slug rename."""
    old = {str(uid): rank_limit(previous_meta[slug]) for slug, uid in previous_ids.items()
           if slug in previous_meta and uid and not previous_meta[slug].get("wm_deleted")}
    for row in current_items:
        before, after = old.get(str(row["id"])), rank_limit(row)
        if before is not None and before != after:
            yield row["slug"], before, after


# The active-only sidecar predates this guard. This exact historical owner is
# attested by AdminRoc/Ws-Web-assets@52b7b366 .github/scripts/wm-retired-items.json.
REVIEWED_RETIRED_OWNERS = {"praghasa_throne_room_scene": "6214e890e3c4660048a8b981"}


def build_slug_renames(previous_meta, previous_ids, current_items, minimum=1500):
    """Map historical slug -> current slug, rejecting any unprovable identity loss.

    `previous_ids` is the sidecar keyed by the previous slug. On the one-time
    migration from the legacy schema, exact unique English names bridge renamed
    slugs; an unchanged slug is accepted only when its English name also matches.
    """
    validate_current_items(current_items, minimum=minimum)
    current_by_id = {str(item['id']): item for item in current_items}
    current_by_slug = {item['slug']: item for item in current_items}
    current_by_name = {}
    for item in current_items:
        key = _name_key(english_name(item))
        if key:
            current_by_name.setdefault(key, []).append(item)

    renames = {}
    claimed_ids = set()
    unresolved = []
    previous_ids = previous_ids or {}
    for old_slug, old in (previous_meta or {}).items():
        if not valid_slug(old_slug) or not isinstance(old, dict):
            raise ValueError("Invalid historical item catalog entry")
        old_id = str(previous_ids.get(old_slug) or old.get('wm_id') or '')
        if old.get('wm_deleted') is True:
            old_id = old_id or REVIEWED_RETIRED_OWNERS.get(old_slug, '')
            reused = current_by_slug.get(old_slug)
            if reused is not None and str(reused["id"]) != old_id:
                raise ValueError(f'retired WM slug has a different or unproven owner: {old_slug}')
            current = current_by_id.get(old_id)
            if current is None:
                continue
        elif old_id:
            current = current_by_id.get(old_id)
        else:
            old_name = _name_key(old.get('name'))
            direct = current_by_slug.get(old_slug)
            if direct and old_name and _name_key(english_name(direct)) == old_name:
                current = direct
            else:
                matches = current_by_name.get(old_name, []) if old_name else []
                current = matches[0] if len(matches) == 1 else None
        if current is None:
            unresolved.append(old_slug)
            continue
        current_id = str(current['id'])
        if current_id in claimed_ids:
            raise ValueError('multiple published price items map to one current stable id')
        claimed_ids.add(current_id)
        if old_slug != current['slug']:
            renames[old_slug] = current['slug']

    if len(set(renames.values())) != len(renames):
        raise ValueError('multiple historical slugs map to one current slug')
    if unresolved:
        raise ValueError('WM item manifest lost %d published identities: %s' %
                         (len(unresolved), ', '.join(unresolved[:8])))
    return renames


def remap_previous_metadata(previous_meta, renames):
    """Keep metadata attached to an item when its public slug changes."""
    remapped = dict(previous_meta or {})
    for old_slug, new_slug in renames.items():
        if old_slug in remapped:
            remapped[new_slug] = remapped[old_slug]
    return remapped


def validate_new_slug_history(data_dir, previous_meta, previous_ids, items):
    new_items = {item["slug"]: str(item["id"]) for item in items
                 if item["slug"] not in previous_meta}
    if not new_items:
        return
    for slug in new_items.keys() & previous_ids.keys():
        if new_items[slug] != previous_ids[slug]:
            raise ValueError("Historical price slug has another owner: " + slug)
    unresolved = set(new_items) - previous_ids.keys()
    if not unresolved:
        return
    root = Path(data_dir)
    for slug in unresolved:
        if (root / "series" / (slug + ".json")).exists():
            raise ValueError("Historical price series has an unknown owner: " + slug)
    for kind in ("snapshots", "daily"):
        for path in sorted((root / kind).glob("*.json")):
            _, document = read_json(path)
            batches = document.get("batches") if kind == "snapshots" else [document]
            if not isinstance(batches, list):
                raise ValueError(f"Invalid historical snapshot: {path}")
            for batch in batches:
                bucket = batch.get("items") if isinstance(batch, dict) else None
                if not isinstance(bucket, dict):
                    raise ValueError(f"Invalid historical items: {path}")
                if unresolved.intersection(bucket):
                    raise ValueError(f"Historical price sample has an unknown owner: {path}")


def _rekey_items_map(items, renames, source):
    if not isinstance(items, dict):
        raise ValueError("Invalid historical item map: " + source)
    changed = False
    for old_slug, new_slug in renames.items():
        if old_slug not in items:
            continue
        if new_slug in items:
            raise ValueError('historical key collision in %s: %s and %s' %
                             (source, old_slug, new_slug))
        items[new_slug] = items.pop(old_slug)
        changed = True
    return changed


def plan_history_rekeys(data_dir, renames, current_by_slug):
    """Preflight all history collisions and return a write plan without changing files."""
    if not renames:
        return {}, {'snapshots': 0, 'daily': 0, 'series': 0}
    if any(not valid_slug(old) or not valid_slug(new) for old, new in renames.items()):
        raise ValueError("Invalid historical slug migration")
    root = Path(data_dir)
    updates = {}
    counts = {'snapshots': 0, 'daily': 0, 'series': 0}

    for directory, kind in ((root / 'snapshots', 'snapshots'), (root / 'daily', 'daily')):
        if not directory.exists():
            continue
        for path in sorted(directory.glob('*.json')):
            before, document = read_json(path)
            changed = False
            if kind == 'snapshots':
                batches = document.get('batches')
                if not isinstance(batches, list) or not all(isinstance(batch, dict) for batch in batches):
                    raise ValueError(f"Invalid historical snapshot: {path}")
                for batch in batches:
                    changed = _rekey_items_map(batch.get('items'), renames, str(path)) or changed
            else:
                changed = _rekey_items_map(document.get('items'), renames, str(path))
            if changed:
                updates[path] = (before, json_bytes(document))
                counts[kind] += 1

    series_dir = root / 'series'
    if series_dir.exists():
        destinations = set()
        for old_slug in sorted(renames):
            new_slug = renames[old_slug]
            source = series_dir / (old_slug + '.json')
            before, document = read_json(source)
            if document is None:
                continue
            target = series_dir / (new_slug + '.json')
            if new_slug in destinations:
                raise ValueError('multiple series files target %s' % target)
            destinations.add(new_slug)
            if target.exists():
                raise ValueError('series file collision: %s already exists' % target)
            if document.get("slug") != old_slug or not isinstance(document.get("days"), list):
                raise ValueError('invalid series document: %s' % source)
            document['slug'] = new_slug
            meta = current_by_slug.get(new_slug) or {}
            i18n = meta.get('i18n') or {}
            en = (i18n.get('en') or {}).get('name') or meta.get('name') or new_slug
            zh = ((i18n.get('zh-hans') or {}).get('name') or
                  (i18n.get('zh') or {}).get('name') or en)
            document['name'] = en
            document['name_zh'] = zh
            document['category'] = meta.get('category') or document.get('category') or 'other'
            updates[target] = (None, json_bytes(document))
            updates[source] = (before, None)
            counts['series'] += 1

    return updates, counts


def apply_history_rekeys(data_dir, renames, current_by_slug):
    """Apply the fully preflighted history migration on the workflow runner."""
    updates, counts = plan_history_rekeys(data_dir, renames, current_by_slug)
    replace_documents(updates)
    return counts


def identity_document(items):
    mapping = {item['slug']: str(item['id']) for item in items}
    return {'schema_version': 1, 'source': 'warframe.market/v2/items', 'items': mapping}
