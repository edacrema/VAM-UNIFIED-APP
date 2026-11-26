import { useEffect, useState } from "react";
import {
  archiveSecondaryBasket,
  getBasketHistory,
  saveCountryBasket,
} from "./api";
import {
  BasketUIValidationError,
  DEFAULT_PRIMARY_NAME,
  NATIONAL_SCOPE,
  PRIMARY_ROLE,
  SELECTED_REGIONS_SCOPE,
  basketItemName,
  basketItems,
  buildBasketSavePayload,
  buildEditorRows,
  unavailableBasketRegions,
  type BasketEditorRow,
} from "./basketUi";
import type { FoodBasket, RawCommodity } from "./types";

export default function BasketCard({
  role,
  country,
  basket,
  rawCommodities,
  regions,
  onChanged,
}: {
  role: "primary" | "secondary";
  country: string;
  basket: FoodBasket | null;
  rawCommodities: Array<RawCommodity | string>;
  regions: string[];
  onChanged: (flashMessage: string) => Promise<void>;
}) {
  const isPrimary = role === PRIMARY_ROLE;
  const label = isPrimary ? "Primary basket" : "Second basket";
  const [editing, setEditing] = useState<boolean>(isPrimary && !basket);
  const [confirmArchive, setConfirmArchive] = useState(false);
  const [busy, setBusy] = useState(false);
  const [errors, setErrors] = useState<string[]>([]);

  const [basketName, setBasketName] = useState("");
  const [shortDescription, setShortDescription] = useState("");
  const [scopeType, setScopeType] = useState(NATIONAL_SCOPE);
  const [selectedRegions, setSelectedRegions] = useState<string[]>([]);
  const [rows, setRows] = useState<BasketEditorRow[]>([]);
  const [changeNote, setChangeNote] = useState("");
  const [history, setHistory] = useState<FoodBasket[] | null>(null);

  useEffect(() => {
    setEditing(isPrimary && !basket);
    setConfirmArchive(false);
    setErrors([]);
    setHistory(null);
  }, [country, basket?.basket_version_id, isPrimary]);

  useEffect(() => {
    if (!editing) return;
    setBasketName(
      basket?.basket_name ?? (isPrimary ? DEFAULT_PRIMARY_NAME : ""),
    );
    setShortDescription(basket?.short_description ?? "");
    setScopeType(basket?.scope_type || NATIONAL_SCOPE);
    setSelectedRegions(basket?.regions ?? []);
    setRows(buildEditorRows(rawCommodities, basket));
    setChangeNote("");
    setErrors([]);
  }, [editing, country, basket?.basket_version_id]);

  const staleRegions = unavailableBasketRegions(basket, regions);
  const availableKeySet = new Set(regions.map((r) => r.trim().toLowerCase()));
  const regionOptions = [
    ...regions,
    ...staleRegions.filter((r) => !availableKeySet.has(r.toLowerCase())),
  ];

  async function handlePublish() {
    setErrors([]);
    let payload;
    try {
      payload = buildBasketSavePayload({
        role,
        basketName,
        shortDescription,
        scopeType,
        selectedRegions,
        availableRegions: regions,
        editedRows: rows,
        changeNote,
        createdByUserId: "web",
      });
    } catch (err) {
      if (err instanceof BasketUIValidationError) {
        setErrors(err.errors);
        return;
      }
      setErrors([String(err)]);
      return;
    }

    setBusy(true);
    try {
      await saveCountryBasket(country, role, payload);
      setEditing(false);
      await onChanged(`${label} published.`);
    } catch (err) {
      setErrors([String(err)]);
    } finally {
      setBusy(false);
    }
  }

  async function handleArchive() {
    setBusy(true);
    setErrors([]);
    try {
      await archiveSecondaryBasket(country);
      setConfirmArchive(false);
      await onChanged(
        "Second basket removed. Historical versions were preserved.",
      );
    } catch (err) {
      setErrors([String(err)]);
    } finally {
      setBusy(false);
    }
  }

  async function loadHistory() {
    if (history !== null) {
      setHistory(null);
      return;
    }
    try {
      const resp = await getBasketHistory(country, role);
      setHistory(resp.versions);
    } catch (err) {
      setErrors([String(err)]);
    }
  }

  const items = basketItems(basket);
  const scopeSummary =
    basket?.scope_type === SELECTED_REGIONS_SCOPE
      ? `Selected regions: ${(basket.regions ?? []).join(", ") || "none"}`
      : "National";

  return (
    <section className="panel stack" aria-label={`${label} configuration`}>
      <div className="panel-heading">
        <div>
          <span className="eyebrow">{isPrimary ? "REQUIRED" : "OPTIONAL"}</span>
          <h3>
            {label} {basket ? `· ${basket.basket_name}` : ""}
          </h3>
        </div>
        <span className="badge">
          {basket ? `v${basket.version_number ?? 1} active` : "Not configured"}
        </span>
      </div>

      {!basket && isPrimary && (
        <div className="warning-box">
          No primary food basket exists for this country. Publish one before
          generating a bulletin.
        </div>
      )}
      {!basket && !isPrimary && !editing && (
        <div>
          <p>No second basket is configured for this country.</p>
          <button onClick={() => setEditing(true)}>Add second basket</button>
        </div>
      )}

      {basket && (
        <div>
          {basket.short_description && <p>{basket.short_description}</p>}
          <p className="field-hint">
            {scopeSummary} · {items.length} item(s) · Published:{" "}
            {basket.created_at || "n/a"}
            {basket.change_note ? ` · Note: ${basket.change_note}` : ""}
          </p>
          {items.length > 0 && (
            <div className="data-table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Commodity</th>
                    <th>Quantity</th>
                    <th>Unit</th>
                    <th>Note</th>
                  </tr>
                </thead>
                <tbody>
                  {items.map((item, idx) => (
                    <tr key={idx}>
                      <td>{basketItemName(item)}</td>
                      <td>{item.weight_quantity}</td>
                      <td>{item.databridges_unit || item.unit || ""}</td>
                      <td>{item.item_note || ""}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          <div className="actions">
            {!editing && (
              <button onClick={() => setEditing(true)}>
                Edit {label.toLowerCase()}
              </button>
            )}
            {!isPrimary && !confirmArchive && (
              <button onClick={() => setConfirmArchive(true)}>
                Remove second basket
              </button>
            )}
            <button onClick={() => void loadHistory()}>
              {history ? "Hide version history" : "Version history"}
            </button>
          </div>
        </div>
      )}

      {confirmArchive && (
        <div className="warning-box">
          <p>
            Remove the active second basket? Its immutable versions and history
            will remain available.
          </p>
          <div className="actions">
            <button
              className="primary"
              disabled={busy}
              onClick={() => void handleArchive()}
            >
              Confirm removal
            </button>
            <button disabled={busy} onClick={() => setConfirmArchive(false)}>
              Cancel
            </button>
          </div>
        </div>
      )}

      {history && (
        <div className="source-card">
          <h4>Saved {label.toLowerCase()} versions</h4>
          {!history.length && <p>No historical versions recorded.</p>}
          {history.map((v) => (
            <p key={v.basket_version_id} className="field-hint">
              v{v.version_number} · {v.basket_name} ({v.status || "saved"}) ·{" "}
              {v.created_at || ""} · {v.items.length} item(s)
            </p>
          ))}
        </div>
      )}

      {errors.map((err, idx) => (
        <p key={idx} role="alert">
          {err}
        </p>
      ))}

      {editing && (
        <div className="source-card stack">
          <p className="field-hint">
            Saved basket versions are shared across users and publish
            immediately.
          </p>
          <div className="form-grid">
            <div className="field">
              <label htmlFor={`${role}-basket-name`}>Basket name</label>
              <input
                id={`${role}-basket-name`}
                value={basketName}
                onChange={(e) => setBasketName(e.target.value)}
                placeholder={isPrimary ? DEFAULT_PRIMARY_NAME : "Urban basket"}
              />
            </div>
            <div className="field">
              <label htmlFor={`${role}-scope`}>Geographic scope</label>
              <select
                id={`${role}-scope`}
                value={scopeType}
                onChange={(e) => setScopeType(e.target.value)}
              >
                <option value={NATIONAL_SCOPE}>National</option>
                <option value={SELECTED_REGIONS_SCOPE}>Selected regions</option>
              </select>
            </div>
          </div>

          <div className="field">
            <label htmlFor={`${role}-description`}>Short description</label>
            <textarea
              id={`${role}-description`}
              value={shortDescription}
              onChange={(e) => setShortDescription(e.target.value)}
              placeholder={
                isPrimary
                  ? "Optional for MEB; required for a custom primary name."
                  : "For example: affordability proxy, emergency ration, urban basket."
              }
            />
          </div>

          {scopeType === SELECTED_REGIONS_SCOPE && (
            <div className="field">
              <span className="field-label">Basket regions</span>
              {staleRegions.length > 0 && (
                <div className="warning-box">
                  These saved regions are no longer available in the active
                  cache and cannot be republished: {staleRegions.join(", ")}
                </div>
              )}
              <div
                className="chip-selector"
                role="group"
                aria-label="Basket regions"
              >
                {regionOptions.map((reg) => {
                  const checked = selectedRegions.includes(reg);
                  const isAvailable = availableKeySet.has(reg.toLowerCase());
                  return (
                    <label
                      key={reg}
                      className={`chip-option ${checked ? "selected" : ""}`}
                    >
                      <input
                        type="checkbox"
                        checked={checked}
                        onChange={(e) =>
                          setSelectedRegions((prev) =>
                            e.target.checked
                              ? [...prev, reg]
                              : prev.filter((item) => item !== reg),
                          )
                        }
                      />
                      {isAvailable ? reg : `${reg} (unavailable)`}
                    </label>
                  );
                })}
              </div>
            </div>
          )}

          {rows.some((r) => !r.available) && (
            <div className="warning-box">
              Unavailable saved commodities remain visible below. Uncheck and
              replace them before publishing.
            </div>
          )}

          <div className="data-table-wrap">
            <table
              className="data-table"
              aria-label={`${label} commodity items`}
            >
              <thead>
                <tr>
                  <th>Include</th>
                  <th>Available</th>
                  <th>Commodity</th>
                  <th>Unit</th>
                  <th>Quantity</th>
                  <th>Note</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((row, idx) => (
                  <tr key={row.commodityId}>
                    <td>
                      <input
                        type="checkbox"
                        aria-label={`Include ${row.commodity}`}
                        checked={row.include}
                        onChange={(e) =>
                          setRows((prev) =>
                            prev.map((item, i) =>
                              i === idx
                                ? { ...item, include: e.target.checked }
                                : item,
                            ),
                          )
                        }
                      />
                    </td>
                    <td>{row.available ? "Yes" : "No"}</td>
                    <td>{row.commodity}</td>
                    <td>{row.unit}</td>
                    <td>
                      <input
                        type="number"
                        min={0}
                        step={0.01}
                        aria-label={`Quantity for ${row.commodity}`}
                        value={row.quantity}
                        onChange={(e) =>
                          setRows((prev) =>
                            prev.map((item, i) =>
                              i === idx
                                ? {
                                    ...item,
                                    quantity: Number(e.target.value || 0),
                                  }
                                : item,
                            ),
                          )
                        }
                      />
                    </td>
                    <td>
                      <input
                        type="text"
                        aria-label={`Note for ${row.commodity}`}
                        value={row.note}
                        onChange={(e) =>
                          setRows((prev) =>
                            prev.map((item, i) =>
                              i === idx
                                ? { ...item, note: e.target.value }
                                : item,
                            ),
                          )
                        }
                      />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="field">
            <label htmlFor={`${role}-change-note`}>Change note</label>
            <input
              id={`${role}-change-note`}
              value={changeNote}
              onChange={(e) => setChangeNote(e.target.value)}
              placeholder="Optional note for this published basket version"
            />
          </div>

          <div className="actions">
            <button
              className="primary"
              disabled={busy}
              onClick={() => void handlePublish()}
            >
              Publish {label.toLowerCase()}
            </button>
            {(basket || !isPrimary) && (
              <button disabled={busy} onClick={() => setEditing(false)}>
                Cancel
              </button>
            )}
          </div>
        </div>
      )}
    </section>
  );
}
