/*
 * This file is part of ViaBackwards - https://github.com/ViaVersion/ViaBackwards
 * Copyright (C) 2016-2026 ViaVersion and contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.viaversion.viabackwards;

import com.viaversion.nbt.tag.CompoundTag;
import com.viaversion.nbt.tag.ListTag;
import com.viaversion.nbt.tag.StringTag;
import com.viaversion.nbt.tag.Tag;
import com.viaversion.viaversion.ViaManagerImpl;
import com.viaversion.viaversion.api.Via;
import com.viaversion.viaversion.api.eagler.EaglerModern;
import com.viaversion.viaversion.api.platform.ViaPlatformLoader;
import com.viaversion.viaversion.api.protocol.packet.State;
import com.viaversion.viaversion.api.protocol.version.ProtocolVersion;
import com.viaversion.viaversion.api.type.Types;
import com.viaversion.viaversion.commands.ViaCommandHandler;
import com.viaversion.viaversion.connection.UserConnectionImpl;
import com.viaversion.viaversion.libs.gson.JsonArray;
import com.viaversion.viaversion.libs.gson.JsonObject;
import com.viaversion.viaversion.libs.gson.JsonParser;
import com.viaversion.viaversion.platform.NoopInjector;
import com.viaversion.viaversion.protocol.ProtocolPipelineImpl;
import com.viaversion.viaversion.protocols.v1_12to1_12_1.packet.ClientboundPackets1_12_1;
import com.viaversion.viaversion.protocols.v26_2to26_3.packet.ClientboundPackets26_3;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import java.io.File;
import java.util.UUID;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A 26.3 server's packets through the whole ViaVersion + ViaBackwards chain to a 1.12.2 client, with and without the
 * EaglerModern features.
 */
final class EaglerModernPipelineTest {

    private static final int TEXT = EaglerModern.HEX_JSON | EaglerModern.LEGACY_HEX | EaglerModern.SHADOW_COLOR | EaglerModern.LONG_TEAM_TEXT;

    @BeforeAll
    static void bootstrap(@TempDir final File dataFolder) throws InterruptedException {
        ViaManagerImpl.initAndLoad(new TestViaVersionPlatform(), new NoopInjector(), new ViaCommandHandler(false), ViaPlatformLoader.NOOP);
        new TestViaBackwardsPlatform(dataFolder).init(new File(dataFolder, "config.yml"));
        while (!Via.getManager().getProtocolManager().checkForMappingCompletion(true)) {
            Thread.sleep(100);
        }
    }

    private static UserConnectionImpl user(final int features) {
        final EmbeddedChannel channel = new EmbeddedChannel(new io.netty.channel.ChannelInboundHandlerAdapter());
        channel.pipeline().addLast(Via.getManager().getInjector().getEncoderName(), new ChannelOutboundHandlerAdapter());
        final UserConnectionImpl user = new UserConnectionImpl(channel, true);
        final UUID uuid = UUID.randomUUID();
        user.getProtocolInfo().setUuid(uuid);
        user.getProtocolInfo().setProtocolVersion(ProtocolVersion.v1_12_2);
        user.getProtocolInfo().setServerProtocolVersion(ProtocolVersion.v26_3);
        user.getProtocolInfo().setClientState(State.PLAY);
        user.getProtocolInfo().setServerState(State.PLAY);
        final ProtocolPipelineImpl pipeline = new ProtocolPipelineImpl(user);
        Via.getManager().getProtocolManager().getProtocolPath(ProtocolVersion.v1_12_2, ProtocolVersion.v26_3).forEach(entry -> pipeline.add(entry.protocol()));
        if (features != 0) {
            EaglerModern.set(uuid, 1, features);
        }
        return user;
    }

    private static ByteBuf send(final UserConnectionImpl user, final ClientboundPackets26_3 type, final Consumer<ByteBuf> body) throws Exception {
        final ByteBuf buf = Unpooled.buffer();
        Types.VAR_INT.writePrimitive(buf, type.getId());
        body.accept(buf);
        user.transformClientbound(buf, io.netty.handler.codec.EncoderException::new);
        return buf;
    }

    static Tag gradient() {
        final CompoundTag root = new CompoundTag();
        root.putString("text", "");
        final ListTag<CompoundTag> extra = new ListTag<>(CompoundTag.class);
        final String[] colors = {"#ff5555", "#ff8844", "#ffbb33"};
        for (int i = 0; i < 3; i++) {
            final CompoundTag letter = new CompoundTag();
            letter.putString("text", String.valueOf("Arc".charAt(i)));
            letter.putString("color", colors[i]);
            extra.add(letter);
        }
        root.put("extra", extra);
        root.putInt("shadow_color", 0x80112233);
        return root;
    }

    private static JsonObject chat(final int features) throws Exception {
        final ByteBuf out = send(user(features), ClientboundPackets26_3.SYSTEM_CHAT, buf -> {
            Types.TAG.write(buf, gradient());
            buf.writeBoolean(false);
        });
        assertEquals(ClientboundPackets1_12_1.CHAT.getId(), Types.VAR_INT.readPrimitive(out));
        return JsonParser.parseString(Types.STRING.read(out)).getAsJsonObject();
    }

    @Test
    void chatKeepsHexAndShadowForCapableClients() throws Exception {
        final JsonObject json = chat(TEXT);
        final String serialized = json.toString();
        assertTrue(serialized.contains("\"color\":\"#ff5555\""), serialized);
        assertTrue(serialized.contains("\"color\":\"#ff8844\""), serialized);
        assertTrue(serialized.contains("\"color\":\"#ffbb33\""), serialized);
        assertTrue(serialized.contains("\"shadow_color\":" + 0x80112233), serialized);
        assertFalse(serialized.contains("viaversion:eagler_hex"), serialized);
    }

    @Test
    void chatIsStockForOtherClients() throws Exception {
        final String serialized = chat(0).toString();
        assertFalse(serialized.contains("#"), serialized);
        assertFalse(serialized.contains("shadow_color"), serialized);
    }

    private static String[] team(final int features) throws Exception {
        final ByteBuf out = send(user(features), ClientboundPackets26_3.SET_PLAYER_TEAM, buf -> {
            Types.STRING.write(buf, "vip");
            buf.writeByte(0);
            Types.TAG.write(buf, new StringTag("VIP team"));
            final CompoundTag prefix = new CompoundTag();
            prefix.putString("text", "[Champion of Arch] ");
            prefix.putString("color", "#ffaa01");
            Types.TAG.write(buf, prefix);
            Types.TAG.write(buf, new StringTag(""));
            Types.VAR_INT.writePrimitive(buf, 0);
            Types.VAR_INT.writePrimitive(buf, 0);
            Types.BOOL_OPTIONAL_VAR_INT.write(buf, null);
            buf.writeByte(0);
            Types.STRING_ARRAY.write(buf, new String[]{"Player"});
        });
        assertEquals(ClientboundPackets1_12_1.SET_PLAYER_TEAM.getId(), Types.VAR_INT.readPrimitive(out));
        Types.STRING.read(out);
        out.readByte();
        final String display = Types.STRING.read(out);
        final String prefix = Types.STRING.read(out);
        final String suffix = Types.STRING.read(out);
        return new String[]{display, prefix, suffix};
    }

    @Test
    void teamPrefixKeepsHexAndLengthForCapableClients() throws Exception {
        final String[] modern = team(TEXT);
        assertTrue(modern[1].startsWith("§x§f§f§a§a§0§1[Champion of Arch] "), modern[1]);

        final String[] stock = team(0);
        assertTrue(stock[1].length() <= 16, stock[1]);
        assertFalse(stock[1].contains("§x"), stock[1]);
    }

    private static String[] tabList(final int features) throws Exception {
        final ByteBuf out = send(user(features), ClientboundPackets26_3.TAB_LIST, buf -> {
            Types.TAG.write(buf, gradient());
            Types.TAG.write(buf, gradient());
        });
        assertEquals(ClientboundPackets1_12_1.TAB_LIST.getId(), Types.VAR_INT.readPrimitive(out));
        return new String[]{Types.STRING.read(out), Types.STRING.read(out)};
    }

    @Test
    void tabListHeaderAndFooterKeepHex() throws Exception {
        final String[] modern = tabList(TEXT);
        assertTrue(modern[0].contains("#ff8844") && modern[1].contains("#ffbb33"), modern[0]);
        assertTrue(modern[0].contains("shadow_color"), modern[0]);
        assertFalse(tabList(0)[0].contains("#"));
    }

    private static String bossBar(final int features) throws Exception {
        final ByteBuf out = send(user(features), ClientboundPackets26_3.BOSS_EVENT, buf -> {
            Types.UUID.write(buf, UUID.randomUUID());
            Types.VAR_INT.writePrimitive(buf, 0);
            Types.TAG.write(buf, gradient());
            buf.writeFloat(0.5F);
            Types.VAR_INT.writePrimitive(buf, 1);
            Types.VAR_INT.writePrimitive(buf, 0);
            buf.writeByte(0);
        });
        assertEquals(ClientboundPackets1_12_1.BOSS_EVENT.getId(), Types.VAR_INT.readPrimitive(out));
        Types.UUID.read(out);
        assertEquals(0, Types.VAR_INT.readPrimitive(out));
        return Types.STRING.read(out);
    }

    @Test
    void nativeBossBarTitlesKeepHexOn1_12() throws Exception {
        final String modern = bossBar(TEXT);
        assertTrue(modern.contains("#ff5555"), modern);
        assertFalse(bossBar(0).contains("#"));
    }

    private static String disconnect(final int features) throws Exception {
        final ByteBuf out = send(user(features), ClientboundPackets26_3.DISCONNECT, buf -> Types.TAG.write(buf, gradient()));
        assertEquals(ClientboundPackets1_12_1.DISCONNECT.getId(), Types.VAR_INT.readPrimitive(out));
        return Types.STRING.read(out);
    }

    @Test
    void disconnectReasonsKeepHex() throws Exception {
        assertTrue(disconnect(TEXT).contains("#ffbb33"), disconnect(TEXT));
        assertFalse(disconnect(0).contains("#"));
    }
}
