import { defineComponent, h, markRaw, type Component, type PropType } from "vue";
import {
  AlignCenter,
  AlignLeft,
  AlignRight,
  Blockquote,
  Bold,
  BulletList,
  FontColor,
  H2,
  H3,
  H4,
  HorizontalRule,
  InlineCode,
  InsertImage,
  InsertLink,
  InsertTable,
  InsertVideo,
  Italic,
  OrderedList,
  Paragraph,
  Separator,
  Strike,
  type CommandMenuItem,
  type MenuGroupItem,
  type MenuItem,
  type TiptapEditor,
} from "frappe-ui/editor";
import LucideAlignLeft from "~icons/lucide/align-left";
import LucideEllipsis from "~icons/lucide/ellipsis";
import LucideHeading from "~icons/lucide/heading";
import ListGroupButton from "./ListGroupButton.vue";
import MenuButton from "./MenuButton.vue";
//// Neoffice — frappe-ui names its buttons in English for every reader; see readersToolbar.js
import { translate as __ } from "../../../utils/translate";
import { readersToolbar } from "./readersToolbar.js";

const named = (items: MenuItem[]): MenuItem[] => readersToolbar(items, __);

/**
 * A toolbar item that opens `items` in a menu instead of laying them out in the
 * row; a group item becomes a submenu.
 */
export function menuButton(
  label: string,
  icon: Component | string,
  items: (CommandMenuItem | MenuGroupItem)[]
): MenuItem {
  const component = defineComponent({
    props: { editor: { type: Object as PropType<TiptapEditor>, required: true } },
    setup: (props) => () =>
      h(MenuButton, { editor: props.editor, label, icon, items }),
  });
  return { label, action: () => {}, component: markRaw(component) };
}

/** Bulleted and numbered lists behind one button whose icon follows the active list. */
export const ListGroup: MenuItem = {
  label: "List",
  action: () => {},
  component: markRaw(ListGroupButton),
};

export const ClearFormatting: CommandMenuItem = {
  label: "Clear formatting",
  icon: "lucide-brush-cleaning",
  action: (editor) => editor.chain().focus().unsetAllMarks().clearNodes().run(),
};

/** Every formatting tool in one row: the composer's default. */
//// Neoffice — named(): the tooltips are in the reader's language
export const fullToolbar: MenuItem[] = named([
  Paragraph,
  H2,
  H3,
  H4,
  Separator,
  Bold,
  Italic,
  FontColor,
  Separator,
  AlignLeft,
  AlignCenter,
  AlignRight,
  BulletList,
  OrderedList,
  Separator,
  InsertImage,
  InsertVideo,
  InsertLink,
  Blockquote,
  InlineCode,
  HorizontalRule,
  InsertTable,
]); //// Neoffice — closes named()

/** The tools most replies use, one click each; the rest under a More menu. */
//// Neoffice — named(): the tooltips are in the reader's language
export const compactToolbar: MenuItem[] = named([
  Bold,
  Italic,
  InsertLink,
  ListGroup,
  Blockquote,
  InlineCode,
  InsertImage,
  menuButton("More formatting", LucideEllipsis, [
    {
      type: "group",
      label: "Text style",
      icon: LucideHeading,
      items: [Paragraph, H2, H3, H4],
    },
    {
      type: "group",
      label: "Align",
      icon: LucideAlignLeft,
      items: [AlignLeft, AlignCenter, AlignRight],
    },
    Strike,
    HorizontalRule,
    InsertVideo,
    InsertTable,
    ClearFormatting,
  ]),
]); //// Neoffice — closes named()
