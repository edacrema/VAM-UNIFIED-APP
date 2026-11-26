import { describe, expect, test } from "vitest";
import {
  BasketUIValidationError,
  additionalCommodityIds,
  buildBasketSavePayload,
  buildEditorRows,
  lockedCommodityIds,
  runCommodityNames,
  scopeOverlapErrors,
} from "../src/features/price-bulletin/basketUi";
import { orderedLiveOutputSections } from "../src/shared-ui/LiveOutputsPanel";
import type { FoodBasket } from "../src/features/price-bulletin/types";

const RAW_COMMODITIES = [
  { id: 1, name: "Maize", unit: "kg", priced: true },
  { id: 2, name: "Beans", unit: "kg", priced: true },
  { id: 3, name: "Oil", unit: "litre", priced: false },
];

describe("Price Bulletin basketUi helpers", () => {
  test("buildEditorRows retains unavailable saved items and excludes unpriced options", () => {
    const basket: FoodBasket = {
      basket_version_id: "p-v1",
      basket_role: "primary",
      basket_name: "MEB",
      scope_type: "national",
      items: [
        {
          commodity_id: 1,
          commodity_name_snapshot: "Old Maize",
          weight_quantity: 2,
        },
        {
          commodity_id: 99,
          commodity_name_snapshot: "Legacy cereal",
          databridges_unit: "bag",
          weight_quantity: 3,
        },
      ],
    };
    const rows = buildEditorRows(RAW_COMMODITIES, basket);
    expect(rows.map((r) => r.commodityId)).toEqual([1, 2, 99]);
    expect(rows[0]).toMatchObject({
      include: true,
      available: true,
      commodity: "Maize",
      quantity: 2,
    });
    expect(rows[2]).toMatchObject({
      include: true,
      available: false,
      commodity: "Legacy cereal",
      unit: "bag",
    });
  });

  test("buildBasketSavePayload enforces MEB default, custom primary description, and positive weights", () => {
    const valid = buildBasketSavePayload({
      role: "primary",
      basketName: "",
      shortDescription: "",
      scopeType: "national",
      selectedRegions: [],
      availableRegions: ["Juba"],
      editedRows: [
        {
          include: true,
          available: true,
          commodityId: 1,
          commodity: "Maize",
          unit: "kg",
          quantity: 5,
          note: "",
        },
      ],
    });
    expect(valid.basket_name).toBe("MEB");
    expect(valid.items).toEqual([
      { commodity_id: 1, weight_quantity: 5, item_note: null },
    ]);

    expect(() =>
      buildBasketSavePayload({
        role: "primary",
        basketName: "Custom Basket",
        shortDescription: "",
        scopeType: "national",
        selectedRegions: [],
        availableRegions: ["Juba"],
        editedRows: [
          {
            include: true,
            available: true,
            commodityId: 1,
            commodity: "Maize",
            unit: "kg",
            quantity: 5,
            note: "",
          },
        ],
      }),
    ).toThrow(BasketUIValidationError);
  });

  test("locked and additional commodity selection and scopeOverlapErrors match VAM contract", () => {
    const primary: FoodBasket = {
      basket_version_id: "p1",
      basket_role: "primary",
      basket_name: "MEB",
      scope_type: "national",
      items: [
        {
          commodity_id: 1,
          commodity_name_snapshot: "Maize",
          weight_quantity: 5,
        },
      ],
    };
    const secondary: FoodBasket = {
      basket_version_id: "s1",
      basket_role: "secondary",
      basket_name: "Urban",
      scope_type: "selected_regions",
      regions: ["Juba"],
      items: [
        {
          commodity_id: 2,
          commodity_name_snapshot: "Beans",
          weight_quantity: 2,
        },
      ],
    };
    const locked = lockedCommodityIds(primary, secondary);
    expect(locked).toEqual([1, 2]);
    expect(
      additionalCommodityIds(
        [...RAW_COMMODITIES, { id: 4, name: "Salt", unit: "kg", priced: true }],
        locked,
      ),
    ).toEqual([4]);
    expect(
      runCommodityNames(
        [...RAW_COMMODITIES, { id: 4, name: "Salt", unit: "kg", priced: true }],
        { includedBaskets: [primary], additionalIds: [4] },
      ),
    ).toEqual(["Maize", "Salt"]);

    expect(
      scopeOverlapErrors([primary, secondary], {
        reportRegions: ["Wau"],
        availableRegions: ["Juba", "Wau"],
      })[0],
    ).toContain("no configured region");
  });

  test("orderedLiveOutputSections prioritizes databridges, seerist, reliefweb", () => {
    const ordered = orderedLiveOutputSections({
      reliefweb: { kind: "documents" },
      extra: { kind: "other" },
      seerist: { kind: "documents" },
      databridges: { kind: "table" },
    });
    expect(ordered.map(([name]) => name)).toEqual([
      "databridges",
      "seerist",
      "reliefweb",
      "extra",
    ]);
  });
});
