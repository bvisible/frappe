<template>
	<TimelineCard content-class="px-3 pb-2">
		<template #header>
			<div class="ps-3" :class="$slots.actions ? 'pe-1.5' : 'pe-3'">
				<slot name="header" :email="email">
					<!-- 40px header row; its center aligns with the gutter avatar -->
					<div class="flex items-center justify-between gap-2 pt-2 sm:min-h-10 sm:pt-0">
						<!-- sender email is hidden; surfaced on hover via tooltip -->
						<!-- //// Neoffice — "Guest" through __(), upstream has it in English -->
						<Tooltip :text="email.data.sender">
							<span class="min-w-0 truncate text-base font-medium text-ink-gray-6">{{
								email?.author?.fullname || __("Guest")
							}}</span>
						</Tooltip>
						<div class="flex items-center gap-2">
							<Badge
								v-if="status.label"
								:label="status.label"
								variant="subtle"
								:theme="status.color"
							/>
							<!-- time sits inline from sm up; below it, on its own line under the name -->
							<TimeAgo
								:timestamp="email.timestamp"
								class="hidden text-sm sm:block"
							/>
							<div v-if="$slots.actions" class="flex items-center gap-1">
								<slot name="actions" />
							</div>
						</div>
					</div>
					<div class="pb-1 sm:hidden">
						<TimeAgo :timestamp="email.timestamp" class="text-sm" />
					</div>
					<div
						v-if="subject || email.data.to || email.data.cc || email.data.bcc"
						class="flex flex-col gap-1 pb-3 text-p-base text-ink-gray-5"
					>
						<div v-if="email.data.to || email.data.cc || email.data.bcc">
							<!-- //// Neoffice — upstream shows its own keys ("To", "cc", "bcc") and adds the colon;
							     the label is a whole translated string, colon included (French puts a space before it) -->
							<template
								v-for="(val, label) in {
									[__('To:')]: email.data.to,
									[__('Cc:')]: email.data.cc,
									[__('Bcc:')]: email.data.bcc,
								}"
								:key="label"
							>
								<!-- //// Neoffice — no colon added here any more -->
								<span v-if="val" class="me-1.5">
									<span class="me-1">{{ label }}</span>
									<span class="text-ink-gray-7">{{
										splitRecipients(val).join(", ")
									}}</span>
								</span>
							</template>
						</div>
						<div v-if="subject">
							<!-- //// Neoffice — through __(), upstream has it in English -->
							<span class="me-1">{{ __("Subject:") }}</span>
							<span class="text-ink-gray-8">{{ subject }}</span>
						</div>
					</div>
				</slot>
			</div>
		</template>

		<!-- content: no top padding so the iframe sits flush to the <hr> and clips at the border -->
		<EmailContent :content="email.data.content" />
		<slot name="footer" :email="email">
			<div v-if="email.data?.attachments?.length" class="mt-2 flex flex-wrap gap-2">
				<AttachmentChip
					v-for="a in email.data.attachments"
					:key="a.file_url"
					:label="a.file_name"
					:url="a.file_url"
				/>
			</div>
		</slot>
	</TimelineCard>
</template>

<script setup lang="ts">
import { Badge, Tooltip } from "frappe-ui";
import { computed } from "vue";
import AttachmentChip from "./AttachmentChip.vue";
import EmailContent from "./EmailContent.vue";
import TimeAgo from "./TimeAgo.vue";
import TimelineCard from "./TimelineCard.vue";
import type { EmailItemProps } from "./types";
import { splitRecipients } from "./utils";
//// Neoffice — the words of an email row are translated
import { translate as __ } from "../../utils/translate";

const props = defineProps<EmailItemProps>();

const subject = computed(() => (props.hideSubject ? "" : props.email.data.subject));

const status = computed(() => {
	const deliveryStatus = props.email.data.deliveryStatus ?? "";
	let color = "red";
	if (["Sent", "Clicked"].includes(deliveryStatus)) color = "green";
	else if (["Sending", "Scheduled"].includes(deliveryStatus)) color = "amber";
	else if (["Opened", "Read"].includes(deliveryStatus)) color = "blue";
	//// Neoffice — upstream shows the stored value in English. "Read" alone is a verb in the catalogue
	//// ("Lire"), so the badge takes the words of Communication's own field, "Read by Recipient".
	const words = deliveryStatus === "Read" ? "Read by Recipient" : deliveryStatus;
	return { label: words && __(words), color };
});
</script>
