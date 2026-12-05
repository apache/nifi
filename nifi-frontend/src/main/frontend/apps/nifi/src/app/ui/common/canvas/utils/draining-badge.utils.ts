/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import * as d3 from 'd3';
import { CanvasConstants } from '../canvas.constants';

/**
 * Space between the badge content and the edge of its background.
 */
export const DRAINING_BADGE_HORIZONTAL_PADDING = 4;

/**
 * Space between the Draining label and the info icon. Wider than the 2px gap of the HTML status
 * badge because canvas units shrink with zoom, and a narrower gap makes the icon touch the label.
 */
export const DRAINING_BADGE_ICON_GAP = 4;

/**
 * The FontAwesome info-circle glyph, shown because the badge opens a tooltip.
 */
const DRAINING_BADGE_ICON = '\uf05a';

/**
 * Appends a hidden Draining badge inside a process group's Queued stats row. The badge is shorter
 * than the row so it never changes the row height. Its horizontal layout is applied by
 * `updateDrainingBadge`, once the label and icon fonts are rendered and can be measured accurately.
 */
export function appendDrainingBadge<PElement extends d3.BaseType, PDatum>(
    details: d3.Selection<SVGGElement, PDatum, PElement, unknown>,
    queuedRowY: number
): d3.Selection<SVGGElement, PDatum, PElement, unknown> {
    const badgeY =
        queuedRowY +
        (CanvasConstants.PROCESS_GROUP_STATS_ROW_HEIGHT - CanvasConstants.PROCESS_GROUP_DRAINING_BADGE_HEIGHT) / 2;
    const contentY = badgeY + CanvasConstants.PROCESS_GROUP_DRAINING_BADGE_HEIGHT / 2;

    const badge = details.append('g').attr('class', 'process-group-draining-badge').style('visibility', 'hidden');

    badge
        .append('rect')
        .attr('class', 'process-group-draining-badge-background')
        .attr('y', badgeY)
        .attr('height', CanvasConstants.PROCESS_GROUP_DRAINING_BADGE_HEIGHT)
        .attr('rx', CanvasConstants.PROCESS_GROUP_DRAINING_BADGE_RADIUS)
        .attr('ry', CanvasConstants.PROCESS_GROUP_DRAINING_BADGE_RADIUS);

    badge
        .append('text')
        .attr('class', 'process-group-draining-badge-label')
        .attr('y', contentY)
        .attr('text-anchor', 'start')
        .attr('dominant-baseline', 'central')
        .text('Draining');

    badge
        .append('text')
        .attr('class', 'process-group-draining-badge-icon')
        .attr('y', contentY)
        .attr('text-anchor', 'start')
        .attr('dominant-baseline', 'central')
        .text(DRAINING_BADGE_ICON);

    return badge;
}

/**
 * Shows or hides the Draining badge previously appended to `details` and returns it so the
 * caller can attach or reset its tooltip. A visible badge is laid out as padding, label, gap, icon,
 * padding, with the icon's right side at the value returned by `getContentRightEdgeX`. The getter
 * is only called while draining, so non-draining groups do not measure their text.
 */
export function updateDrainingBadge<PElement extends d3.BaseType, PDatum>(
    details: d3.Selection<SVGGElement, PDatum, PElement, unknown>,
    draining: boolean,
    getContentRightEdgeX: () => number
): d3.Selection<SVGGElement, PDatum, PElement, unknown> {
    const badge = details
        .select<SVGGElement>('g.process-group-draining-badge')
        .style('visibility', draining ? 'visible' : 'hidden');

    if (draining) {
        const label = badge.select<SVGTextElement>('text.process-group-draining-badge-label');
        const icon = badge.select<SVGTextElement>('text.process-group-draining-badge-icon');
        const labelWidth = (label.node() as SVGTextElement).getComputedTextLength();
        const iconWidth = (icon.node() as SVGTextElement).getComputedTextLength();
        const contentWidth = labelWidth + DRAINING_BADGE_ICON_GAP + iconWidth;
        const labelX = getContentRightEdgeX() - contentWidth;

        badge
            .select('rect.process-group-draining-badge-background')
            .attr('x', labelX - DRAINING_BADGE_HORIZONTAL_PADDING)
            .attr('width', contentWidth + 2 * DRAINING_BADGE_HORIZONTAL_PADDING);
        label.attr('x', labelX);
        icon.attr('x', labelX + labelWidth + DRAINING_BADGE_ICON_GAP);
    }

    return badge;
}
